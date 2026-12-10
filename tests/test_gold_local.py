"""
Local test of pipeline/03 (Gold) on hand-built GH Archive hours with known answers.
Runs the real pipeline/02 per month first, so 02's output schema is what 03 reads.

  python tests/test_gold_local.py        # needs pyspark==3.5.x + Java

Scenario (window 2018-01..2018-04; repo 1001 = event-stream, renamed in February):
  Jan  dominictarr 3 pushes + alice 1 push + a bot push; issue #1 by alice, answered by
       dominictarr 1.5 h later (alice's own and the bot's comments don't count);
       release v1.0 = ReleaseEvent + tag CreateEvent (counts once); one star.
       An event created Jan 31 23:59:58 sits in BOTH a Jan file and the Feb 1 00h file:
       the Feb run spills it, Gold dedupes it.
  Feb  dominictarr adds right9ctrl; right9ctrl pushes twice and merges bob's PR #2
       (review comment 2.0 h after it opened) -> new controller, top pusher 2/3.
  Mar  1 hour landed, 2 hours 404 -> coverage not ok; event-stream silent.
  Apr  event-stream silent (dormancy counters, days since release = 110).
  Repo 2002 is a target by name only; repo 3003 holds a target's name but another id
  (out of scope). Then a second Gold run with a manifest claiming 6 more Jan hours must
  fail the "landed hours missing from Silver" check.
"""
import gzip
import json
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TMP = Path("/tmp/drr_gold_test")
PY = sys.executable

DOM, RIGHT, BOT, ALICE, BOB = (1, "dominictarr"), (2, "right9ctrl"), (3, "dependabot[bot]"), (5, "alice"), (6, "bob")
ES_OLD, ES = (1001, "dominictarr/es-old"), (1001, "dominictarr/event-stream")
NAME_ONLY, OTHER = (2002, "Some-Org/Name-Only"), (3003, "dominictarr/event-stream")
_id = [8_000_000_000]


def ev(type_, actor, repo, payload, ts, id_=None):
    _id[0] += 1
    return json.dumps({"id": id_ or str(_id[0]), "type": type_,
                       "actor": {"id": actor[0], "login": actor[1]},
                       "repo": {"id": repo[0], "name": repo[1]},
                       "payload": payload, "public": True, "created_at": ts}, separators=(",", ":"))


def push(a, r, ts):
    return ev("PushEvent", a, r, {"ref": "refs/heads/master", "size": 1, "distinct_size": 1}, ts)


def run(*cmd, ok=True):
    print("$", " ".join(map(str, cmd)), flush=True)
    r = subprocess.run(list(map(str, cmd)), capture_output=True, text=True)
    if ok and r.returncode != 0:
        print(r.stdout[-3000:], r.stderr[-6000:])
        raise SystemExit(f"command failed: {cmd[1]}")
    return r


def checks(path):
    return json.loads(next(Path(path).glob("part-*")).read_text())


def main():
    shutil.rmtree(TMP, ignore_errors=True)
    X = "7000000001"  # the Jan 31 23:59:58 event captured twice
    hours = {
        "2018-01-10-0": [push(DOM, ES_OLD, "2018-01-10T00:05:00Z"), push(ALICE, ES_OLD, "2018-01-10T00:10:00Z"),
                         push(BOT, ES_OLD, "2018-01-10T00:20:00Z"),
                         ev("IssuesEvent", ALICE, NAME_ONLY, {"action": "opened", "issue": {
                             "number": 5, "user": {"id": 5, "login": "alice"}, "title": "t", "body": "b"}},
                            "2018-01-10T00:30:00Z"),
                         ev("WatchEvent", BOB, OTHER, {"action": "started"}, "2018-01-10T00:40:00Z")],
        "2018-01-10-1": [push(DOM, ES_OLD, "2018-01-10T01:05:00Z"),
                         ev("IssuesEvent", ALICE, ES_OLD, {"action": "opened", "issue": {
                             "number": 1, "user": {"id": 5, "login": "alice"}, "title": "Bug", "body": "x"}},
                            "2018-01-10T01:00:00Z"),
                         ev("IssueCommentEvent", ALICE, ES_OLD, {"action": "created", "issue": {
                             "number": 1, "user": {"id": 5, "login": "alice"}}}, "2018-01-10T01:30:00Z"),
                         ev("IssueCommentEvent", BOT, ES_OLD, {"action": "created", "issue": {
                             "number": 1, "user": {"id": 5, "login": "alice"}}}, "2018-01-10T01:40:00Z")],
        "2018-01-10-2": [push(DOM, ES_OLD, "2018-01-10T02:05:00Z"),
                         ev("IssueCommentEvent", DOM, ES_OLD, {"action": "created", "issue": {
                             "number": 1, "user": {"id": 5, "login": "alice"}}}, "2018-01-10T02:30:00Z"),
                         ev("ReleaseEvent", DOM, ES_OLD, {"action": "published", "release": {"tag_name": "v1.0"}},
                            "2018-01-10T02:00:00Z"),
                         ev("CreateEvent", DOM, ES_OLD, {"ref": "v1.0", "ref_type": "tag"}, "2018-01-10T01:59:00Z"),
                         ev("WatchEvent", BOB, ES_OLD, {"action": "started"}, "2018-01-10T02:40:00Z"),
                         ev("WatchEvent", BOB, ES_OLD, {"action": "started"}, "2018-01-31T23:59:58Z", id_=X)],
        "2018-02-01-0": [ev("WatchEvent", BOB, ES_OLD, {"action": "started"}, "2018-01-31T23:59:58Z", id_=X),
                         push(DOM, ES, "2018-02-01T00:30:00Z")],
        "2018-02-05-1": [ev("MemberEvent", DOM, ES, {"action": "added", "member": {"id": 2, "login": "right9ctrl"}},
                            "2018-02-05T01:00:00Z"),
                         push(RIGHT, ES, "2018-02-05T01:10:00Z"), push(RIGHT, ES, "2018-02-05T01:20:00Z"),
                         ev("PullRequestEvent", BOB, ES, {"action": "opened", "number": 2, "pull_request": {
                             "number": 2, "merged": False, "user": {"id": 6, "login": "bob"},
                             "title": "Add flatmap-stream", "body": ""}}, "2018-02-05T00:10:00Z")],
        "2018-02-05-2": [ev("PullRequestReviewCommentEvent", RIGHT, ES, {"action": "created", "pull_request": {
                             "number": 2, "user": {"id": 6, "login": "bob"}}}, "2018-02-05T02:10:00Z"),
                         ev("PullRequestEvent", RIGHT, ES, {"action": "closed", "number": 2, "pull_request": {
                             "number": 2, "merged": True, "user": {"id": 6, "login": "bob"},
                             "merged_by": {"id": 2, "login": "right9ctrl"}}}, "2018-02-05T02:20:00Z")],
        "2018-03-15-0": [ev("WatchEvent", ALICE, NAME_ONLY, {"action": "started"}, "2018-03-15T00:10:00Z")],
        **{f"2018-04-02-{h}": [ev("WatchEvent", BOB, NAME_ONLY, {"action": "started"}, f"2018-04-02T0{h}:10:00Z")]
           for h in range(3)},
    }
    for hour, lines in hours.items():
        d = TMP / "bronze" / hour[:4] / hour[5:7]
        d.mkdir(parents=True, exist_ok=True)
        (d / f"{hour}.json.gz").write_bytes(gzip.compress(("\n".join(lines) + "\n").encode()))

    man = TMP / "manifest"
    man.mkdir()
    rows = [(h, "200") for h in hours] + [("2018-03-15-1", "404"), ("2018-03-15-2", "404")]
    (man / "m1.csv").write_text("hour,http_status\n" + "".join(f"{h},{s}\n" for h, s in rows))
    (TMP / "target_repos.csv").write_text("repo_id,repo_name\n1001,dominictarr/event-stream\n,some-org/name-only\n")
    (TMP / "npm_packages.csv").write_text(
        "package,status,version,deprecated,repo_host,github_repo,repo_directory,pkgs_in_repo,n_maintainers,"
        "publisher,download_rank,high_dependents,scoped\n"
        "event-stream,200,4.0.1,False,github,dominictarr/event-stream,,1,1,dominictarr,3703,True,False\n"
        "name-only-pkg,200,1.0.2,False,github,some-org/name-only,,1,2,bob,50,False,False\n"
        "gitlab-pkg,200,2.0.0,False,gitlab,,,1,1,carol,10,False,False\n")
    (TMP / "npm_releases.csv").write_text(
        "package,version,published_at,publisher,n_maintainers\n"
        "event-stream,3.3.4,2016-07-17T07:24:09.767Z,dominictarr,1\n"
        "event-stream,3.3.5,2018-09-05T05:27:47.219Z,right9ctrl,2\n"
        "event-stream,3.3.6,2018-09-16T00:00:00.000Z,right9ctrl,2\n"
        "name-only-pkg,1.0.0,2017-01-01T00:00:00.000Z,,1\n"
        "name-only-pkg,1.0.1,2017-02-01T00:00:00.000Z,alice,1\n"
        "name-only-pkg,1.0.2,2017-03-01T00:00:00.000Z,bob,2\n"
        "unknown-pkg,0.1.0,2017-03-01T00:00:00.000Z,zed,1\n")

    silver = TMP / "silver"
    for mo in ("01", "02", "03", "04"):
        run(PY, ROOT / "pipeline/02_silver_events.py", "--bronze", f"{TMP}/bronze/2018/{mo}/*.json.gz",
            "--targets", TMP / "target_repos.csv", "--out", silver, "--run-id", f"s{mo}")
    assert checks(silver / "_checks/s02")["spill_events"] == 1

    gold = TMP / "gold"
    common = ["--silver", silver, "--targets", TMP / "target_repos.csv", "--packages", TMP / "npm_packages.csv",
              "--releases", TMP / "npm_releases.csv", "--coverage-min", "0.003"]
    run(PY, ROOT / "pipeline/03_gold.py", *common, "--manifest", man, "--out", gold, "--run-id", "g")
    r = checks(gold / "_checks/g")
    print(json.dumps({k: v for k, v in r.items() if k != "spot_check"}, indent=2))
    assert r["checks_failed"] == [], r["checks_failed"]
    assert r["window"] == ["2018-01", "2018-04"] and r["months"] == 4
    assert [m["month"] for m in r["months_coverage_not_ok"]] == ["2018-03"]
    assert r["silver_spill_rows"] == 1 and r["cross_run_duplicates_removed"] == 1
    assert r["events_in_scope"] == 13 + 7 + 1 + 1 + 3, r["events_in_scope"]  # 1001 Jan+Feb, 2002 Jan/Mar/Apr
    assert r["repos"] == 2 and r["dim_repo_rows"] == 3 and r["repos_renamed_in_window"] == 1
    assert r["repos_matched_by_name"] == 1
    assert r["fact_repo_month_rows"] == 8 and r["fact_silent_rows"] == 3
    assert r["dim_actor_rows"] == 5
    assert r["package_repo_join_rate"] == round(2 / 3, 4) and r["package_repo_sk_rate"] == round(2 / 3, 4)
    assert r["publisher_changes"] == 2 and r["releases_without_package_sk"] == 1

    from pyspark.sql import SparkSession
    spark = SparkSession.builder.master("local[2]").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    f = {(x.repo_id, x.month): x for x in spark.read.parquet(str(gold / "fact_repo_month")).collect()}
    dr = {x.repo_sk: x for x in spark.read.parquet(str(gold / "dim_repo")).collect()}
    jan, feb, mar, apr = (f[(1001, m)] for m in ("2018-01", "2018-02", "2018-03", "2018-04"))

    assert (jan.events, jan.bot_events, jan.active_actors) == (13, 2, 3), jan
    assert (jan.pushes, jan.distinct_pushers, jan.top_pusher_login, jan.top_pusher_share) == \
        (4, 2, "dominictarr", 0.75), jan
    assert (jan.control_events, jan.new_controllers, jan.new_controller_logins) == \
        (6, 2, ["alice", "dominictarr"]), jan
    assert jan.releases == 1 and jan.issues_opened == 1 and jan.stars == 2
    assert (jan.responses_n, jan.median_first_response_h) == (1, 1.5), jan
    assert dr[jan.repo_sk].repo_name == "dominictarr/es-old" and not dr[jan.repo_sk].is_current

    assert (feb.events, feb.pushes, feb.top_pusher_login, round(feb.top_pusher_share, 4)) == \
        (7, 3, "right9ctrl", 0.6667), feb
    assert (feb.control_events, feb.distinct_controllers, feb.new_controllers, feb.new_controller_logins,
            feb.new_controller_control_share) == (5, 2, 1, ["right9ctrl"], 0.6), feb
    assert (feb.members_added, feb.members_added_logins) == (1, ["right9ctrl"]), feb
    assert (feb.prs_opened, feb.prs_merged, feb.responses_n, feb.median_first_response_h) == (1, 1, 1, 2.0), feb
    assert dr[feb.repo_sk].repo_name == "dominictarr/event-stream" and dr[feb.repo_sk].is_current
    assert feb.months_since_first_event == 1

    assert mar.events == 0 and mar.months_since_last_event == 1 and mar.repo_sk == feb.repo_sk
    assert (apr.events, apr.months_since_last_event, apr.months_since_last_control, apr.days_since_release,
            apr.months_in_window) == (0, 2, 2, 110, 3), apr
    assert f[(2002, "2018-02")].events == 0 and (3003, "2018-01") not in f

    dm = {x.month: x for x in spark.read.parquet(str(gold / "dim_month")).collect()}
    assert (dm["2018-03"].hours_landed, dm["2018-03"].hours_404, dm["2018-03"].gha_coverage_ok) == (1, 2, False)
    assert dm["2018-02"].hours_expected == 28 * 24 and dm["2018-01"].silver_hours_present == 3
    rel = {(x.package, x.version): x for x in spark.read.parquet(str(gold / "fact_package_release")).collect()}
    assert rel[("event-stream", "3.3.5")].publisher_changed and rel[("event-stream", "3.3.5")].publisher_is_new
    assert rel[("event-stream", "3.3.5")].prev_publisher == "dominictarr"
    assert not rel[("event-stream", "3.3.6")].publisher_changed
    assert not rel[("name-only-pkg", "1.0.1")].publisher_changed  # previous release had no publisher
    assert rel[("event-stream", "3.3.5")].month_sk == 201809
    pk = {x.package: x for x in spark.read.parquet(str(gold / "dim_package")).collect()}
    assert pk["event-stream"].repo_sk == feb.repo_sk and pk["name-only-pkg"].repo_id == 2002
    assert pk["gitlab-pkg"].repo_id is None
    spark.stop()

    # ---- a month whose landed hours are missing from Silver must fail loudly
    man2 = TMP / "manifest_gap"
    man2.mkdir()
    extra = [(f"2018-01-20-{h}", "200") for h in range(6)]
    (man2 / "m1.csv").write_text("hour,http_status\n" + "".join(f"{h},{s}\n" for h, s in rows + extra))
    res = run(PY, ROOT / "pipeline/03_gold.py", *common, "--manifest", man2, "--out", TMP / "gold_gap",
              "--run-id", "gap", ok=False)
    assert res.returncode != 0, "gap run should fail"
    g = checks(TMP / "gold_gap/_checks/gap")
    assert [x["month"] for x in g["silver_hour_gaps"]] == ["2018-01"], g["silver_hour_gaps"]
    print("\nALL LOCAL GOLD TESTS PASSED")


if __name__ == "__main__":
    main()
