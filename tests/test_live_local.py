"""
Local test of the live layer: pipeline/06 (fetch + replay) and pipeline/07
(Structured Streaming alerts), with fixture hours, a fake npm registry and a
tiny Gold. No network, no cloud.

  python tests/test_live_local.py        # needs pyspark + Java

Hour 2026-12-10-1 (batch 0):
  - dominictarr gives right9ctrl write access to event-stream (1001)   -> write_access
  - right9ctrl publishes v3.3.6: ReleaseEvent + tag CreateEvent; npm says the
    publisher is right9ctrl, Gold knows only dominictarr                -> ONE new_npm_publisher
  - dependabot[bot] MemberEvent on a target                             -> ignored (bot)
  - a PR on a non-target repo whose payload nests repo 1001             -> not kept
  - a target event formatted with spaces and keys reordered             -> kept via the JSON fallback
Hour 2026-12-10-2 (batch 1):
  - tag b-pkg@2.0.0 on monorepo 2002, published by alice (known)       -> release (info)
  - v3.3.6 again                                                        -> skipped (seen in batch 0)
  - v3.3.7 by right9ctrl, now known from batch 0                        -> release (info)
  - v9.9.9 (not on npm) and a non-version tag "docs-site"               -> no alert
Then: re-running the stream on the same checkpoint must not reprocess anything.
"""
import gzip
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TMP = Path("/tmp/drr_live_test")
PY = sys.executable
_n = [9_000_000_000]


def run(*cmd, ok=True):
    print("$", " ".join(map(str, cmd)), flush=True)
    r = subprocess.run(list(map(str, cmd)), capture_output=True, text=True)
    if ok and r.returncode != 0:
        print(r.stdout[-4000:], r.stderr[-6000:])
        raise SystemExit(f"command failed: {cmd[1]}")
    return r


def ev(type_, actor, repo, payload, ts, compact=True):
    _n[0] += 1
    d = {"id": str(_n[0]), "type": type_, "actor": {"id": 1, "login": actor},
         "repo": {"id": repo[0], "name": repo[1]}, "payload": payload, "public": True, "created_at": ts}
    if compact:
        return json.dumps(d, separators=(",", ":"))
    d2 = {"id": d["id"], "type": type_, "payload": payload, "created_at": ts, "actor": d["actor"],
          "repo": {"name": repo[1], "id": repo[0]}}            # repo after payload, name before id
    return json.dumps(d2)                                       # with spaces


def main():
    shutil.rmtree(TMP, ignore_errors=True)
    src, npm = TMP / "src", TMP / "npm"
    src.mkdir(parents=True)
    ES, MONO, OTHER = (1001, "dominictarr/event-stream"), (2002, "some-org/mono"), (5555, "noise/repo")
    h1 = [
        ev("MemberEvent", "dominictarr", ES, {"action": "added", "member": {"id": 2, "login": "right9ctrl"}},
           "2026-12-10T01:05:00Z"),
        ev("ReleaseEvent", "right9ctrl", ES, {"action": "published", "release": {"tag_name": "v3.3.6"}},
           "2026-12-10T01:10:00Z"),
        ev("CreateEvent", "right9ctrl", ES, {"ref": "v3.3.6", "ref_type": "tag"}, "2026-12-10T01:09:00Z"),
        ev("MemberEvent", "dependabot[bot]", ES, {"action": "added", "member": {"id": 3, "login": "x"}},
           "2026-12-10T01:11:00Z"),
        ev("PullRequestEvent", "alice", OTHER, {"action": "opened", "number": 1, "pull_request": {
            "head": {"repo": {"id": 1001, "url": "u", "name": "event-stream"}}}}, "2026-12-10T01:12:00Z"),
        ev("WatchEvent", "carol", MONO, {"action": "started"}, "2026-12-10T01:13:00Z", compact=False),
    ] + [ev("WatchEvent", "alice", OTHER, {"action": "started"}, "2026-12-10T01:20:00Z") for _ in range(50)]
    h2 = [
        ev("CreateEvent", "alice", MONO, {"ref": "b-pkg@2.0.0", "ref_type": "tag"}, "2026-12-10T02:01:00Z"),
        ev("ReleaseEvent", "right9ctrl", ES, {"action": "published", "release": {"tag_name": "v3.3.6"}},
           "2026-12-10T02:02:00Z"),
        ev("ReleaseEvent", "right9ctrl", ES, {"action": "published", "release": {"tag_name": "v3.3.7"}},
           "2026-12-10T02:03:00Z"),
        ev("ReleaseEvent", "right9ctrl", ES, {"action": "published", "release": {"tag_name": "v9.9.9"}},
           "2026-12-10T02:04:00Z"),
        ev("CreateEvent", "alice", MONO, {"ref": "docs-site", "ref_type": "tag"}, "2026-12-10T02:05:00Z"),
        ev("PushEvent", "alice", MONO, {"ref": "refs/heads/main"}, "2026-12-10T02:06:00Z"),
        # first version published from CI (npm trusted publishing): a move to CI, not a handoff
        ev("CreateEvent", "alice", MONO, {"ref": "ci-pkg@1.0.0", "ref_type": "tag"}, "2026-12-10T02:07:00Z"),
        # an accepted invitation: GitHub records the invitee as the actor
        ev("MemberEvent", "carol", MONO, {"action": "added", "member": {"id": 9, "login": "carol"}},
           "2026-12-10T02:08:00Z"),
    ] + [ev("WatchEvent", "alice", OTHER, {"action": "started"}, "2026-12-10T02:20:00Z") for _ in range(30)]
    for h, lines in (("2026-12-10-1", h1), ("2026-12-10-2", h2)):
        half = len(lines) // 2   # multi-member gzip, like the real archives
        (src / f"{h}.json.gz").write_bytes(gzip.compress(("\n".join(lines[:half]) + "\n").encode())
                                          + gzip.compress(("\n".join(lines[half:]) + "\n").encode()))
    for pkg, ver, pub, maint in (("event-stream", "3.3.6", "right9ctrl", 2), ("event-stream", "3.3.7", "right9ctrl", 2),
                                 ("b-pkg", "2.0.0", "alice", 1), ("ci-pkg", "1.0.0", "GitHub Actions", 1)):
        (npm / pkg).mkdir(parents=True, exist_ok=True)
        user = {"name": pub}
        if pub == "GitHub Actions":
            user["email"] = "npm-oidc-no-reply@github.com"
        (npm / pkg / ver).write_text(json.dumps({"name": pkg, "version": ver, "_npmUser": user,
                                                 "maintainers": [{"name": f"m{i}"} for i in range(maint)]}))
    (TMP / "targets.csv").write_text("repo_id,repo_name\n1001,dominictarr/event-stream\n2002,some-org/mono\n")

    # tiny Gold
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.master("local[1]").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    g = TMP / "gold"
    spark.createDataFrame([(1001, "event-stream", 3703), (2002, "@scope/a", 50), (2002, "b-pkg", 60),
                           (2002, "ci-pkg", 70)],
                          "repo_id long, package string, download_rank int").write.parquet(str(g / "dim_package"))
    spark.sql("""SELECT * FROM VALUES
        ('event-stream', 'dominictarr', 1, TIMESTAMP '2016-07-17 07:24:09'),
        ('b-pkg', 'alice', 1, TIMESTAMP '2020-01-01 00:00:00'),
        ('@scope/a', 'bob', 1, TIMESTAMP '2020-01-01 00:00:00'),
        ('ci-pkg', 'bob', 1, TIMESTAMP '2020-01-01 00:00:00')
        AS t(package, publisher, n_maintainers, published_at)""").write.parquet(str(g / "fact_package_release"))
    spark.sql("""SELECT * FROM VALUES (1001, '2019-11', 201911, 13, 2), (1001, '2019-12', 201912, 14, 3),
        (2002, '2019-12', 201912, 0, 0) AS t(repo_id, month, month_sk, months_since_last_control, months_since_last_event)
        """).write.parquet(str(g / "fact_repo_month"))
    spark.stop()

    # the poller's regex must agree with Silver's
    silver_re = re.search(r'REPO_RE = r\'(.+)\'', (ROOT / "pipeline/02_silver_events.py").read_text()).group(1)
    sys.path.insert(0, str(ROOT / "pipeline"))
    import importlib.util
    spec = importlib.util.spec_from_file_location("poll06", ROOT / "pipeline/06_live_poll.py")
    poll = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(poll)
    line = h1[1].encode()
    assert int(re.search(silver_re.encode(), line).group(1)) == int(poll.REPO_RX.search(line).group(1)) == 1001

    live = TMP / "live"
    tpl = f"file://{src}/{{hour}}.json.gz"
    # --last with a pretend clock: 2026-12-10-3 isn't published, so it walks back to -2
    out = run(PY, ROOT / "pipeline/06_live_poll.py", "fetch", "--last", "2", "--now", "2026-12-10-3",
              "--source", tpl, "--targets", TMP / "targets.csv", "--out", live).stdout
    print(out)
    log = [json.loads(l) for l in (live / "staged/_fetch_log.jsonl").read_text().splitlines()]
    s1, s2 = log
    assert (s1["hour"], s2["hour"]) == ("2026-12-10-1", "2026-12-10-2"), log
    assert s1["lines"] == len(h1) and s1["kept"] == 5, s1          # 4 ES + 1 reformatted MONO; nested 1001 PR dropped
    assert s1["kept_via_parse"] == 1 and s1["regex_no_match"] >= 1, s1
    assert s2["kept"] == 8, s2
    rerun = run(PY, ROOT / "pipeline/06_live_poll.py", "fetch", "--hours", "2026-12-10-1", "--source", tpl,
                "--targets", TMP / "targets.csv", "--out", live).stdout
    assert "already staged" in rerun

    run(PY, ROOT / "pipeline/06_live_poll.py", "replay", "--pace", "0", "--out", live)
    assert sorted(p.name for p in (live / "inbox").iterdir()) == ["2026-12-10-1.jsonl", "2026-12-10-2.jsonl"]

    args = [PY, ROOT / "pipeline/07_live_stream.py", "--inbox", live / "inbox", "--gold", g, "--out", live,
            "--npm", f"file://{npm}", "--available-now", "--no-mongo"]
    r = run(*args)
    print(r.stdout)
    batches = sorted((live / "batches").glob("batch-*.json"))
    assert len(batches) == 2, batches                               # one hour per micro-batch
    b0, b1 = (json.loads(p.read_text()) for p in batches)
    assert b0["events"] == 5 and b1["events"] == 8, (b0, b1)
    al = [json.loads(l) for p in sorted((live / "alerts").glob("*.jsonl")) for l in p.read_text().splitlines()]
    kinds = [(a["batch_id"], a["kind"], a["details"].get("package"), a["details"].get("version")) for a in al]
    print(json.dumps(kinds, indent=1))
    assert (0, "write_access", None, None) in kinds
    hi = [a for a in al if a["kind"] == "new_npm_publisher"]
    assert len(hi) == 1 and hi[0]["details"]["publisher"] == "right9ctrl" and hi[0]["details"]["version"] == "3.3.6", hi
    assert hi[0]["details"]["maintainers"] == 2 and hi[0]["details"]["maintainers_before"] == 1
    assert hi[0]["context"]["months_without_control_at_gold_end"] == 14 and hi[0]["best_download_rank"] == 3703
    assert (1, "release", "b-pkg", "2.0.0") in kinds                 # monorepo tag, known publisher
    assert (1, "release", "event-stream", "3.3.7") in kinds          # right9ctrl known since batch 0
    assert sum(k[3] == "3.3.6" for k in kinds) == 1                  # not re-alerted in batch 1
    assert b1["npm_not_published"] == 1                              # v9.9.9
    ci = [a for a in al if a["kind"] == "publisher_to_ci"]
    assert len(ci) == 1 and ci[0]["severity"] == "info" and ci[0]["details"]["package"] == "ci-pkg", ci
    wa = sorted((a for a in al if a["kind"] == "write_access"), key=lambda a: a["batch_id"])
    assert [a["details"]["self_accepted"] for a in wa] == [False, True], wa
    assert wa[1]["summary"] == "carol accepted write access to some-org/mono", wa[1]["summary"]
    assert len(al) == 6, kinds                                       # nothing for the bot or docs-site
    assert sum(a["severity"] == "high" for a in al) == 1             # only the real handoff

    # exactly-once: same checkpoint, nothing new to do
    run(*args)
    assert len(list((live / "batches").glob("batch-*.json"))) == 2, "files were reprocessed"
    print("\nALL LOCAL LIVE-LAYER TESTS PASSED")


if __name__ == "__main__":
    main()
