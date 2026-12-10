"""
End-to-end local test of pipeline/01 (landing) and pipeline/02 (Spark Silver)
on synthetic GH Archive hours. No network, no cloud.

  python tests/test_pipeline_local.py            # needs pyspark==3.5.x + Java

Asserts every number against tests/make_gharchive_fixture.py's expected.json,
and that the prefilter changes speed but not results.
"""
import json
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TMP = Path("/tmp/drr_test")
PY = sys.executable


def run(*cmd):
    print("$", " ".join(map(str, cmd)), flush=True)
    r = subprocess.run(list(map(str, cmd)), capture_output=True, text=True)
    if r.returncode != 0:
        print(r.stdout[-3000:], r.stderr[-6000:])
        raise SystemExit(f"command failed: {cmd[1] if len(cmd) > 1 else cmd}")
    return r.stdout


def checks(path):
    f = next(Path(path).glob("part-*"))
    return json.loads(f.read_text())


def main():
    shutil.rmtree(TMP, ignore_errors=True)
    run(PY, ROOT / "tests/make_gharchive_fixture.py", TMP / "fx")
    exp = json.loads((TMP / "fx/expected.json").read_text())
    bronze = TMP / "bronze"
    src = f"file://{TMP}/fx/src/{{hour}}.json.gz"

    # ---- landing: 4 hours requested, hour 8 is missing
    out = run(PY, ROOT / "pipeline/01_land_gharchive.py", "--start", "2018-09-04", "--end", "2018-09-04",
              "--hours", "5,6,7,8", "--dest", bronze, "--source", src, "--workers", "4")
    print(out)
    man = next((bronze / "_manifest").glob("*.csv")).read_text().splitlines()
    assert len(man) == 1 + 4, man
    assert sum(1 for l in man if ",404," in l) == 1, "missing hour not recorded as 404"
    landed_lines = sum(int(l.split(",")[6]) for l in man[1:] if ",200," in l)
    assert landed_lines == exp["lines"], (landed_lines, exp["lines"])  # incl. multi-member gzip
    # rerun is a no-op
    out2 = run(PY, ROOT / "pipeline/01_land_gharchive.py", "--start", "2018-09-04", "--end", "2018-09-04",
               "--hours", "5,6,7,8", "--dest", bronze, "--source", src)
    assert "to fetch: 0" in out2, out2

    # ---- Spark Silver, with and without the prefilter
    results = {}
    for mode in ("pre", "nopre"):
        args = [PY, ROOT / "pipeline/02_silver_events.py",
                "--bronze", f"{bronze}/2018/09/*.json.gz",
                "--manifest", bronze / "_manifest",
                "--targets", TMP / "fx/target_repos.csv",
                "--out", TMP / f"silver_{mode}", "--run-id", mode]
        if mode == "nopre":
            args.append("--no-prefilter")
        run(*args)
        results[mode] = checks(TMP / f"silver_{mode}/_checks/{mode}")

    r = results["pre"]
    print(json.dumps(r, indent=2))
    assert r["checks_failed"] == [], r["checks_failed"]
    assert r["bronze_lines_read"] == exp["lines"]
    assert r["silver_events"] == exp["silver_events"], (r["silver_events"], exp["silver_events"])
    assert r["control_events"] == exp["control_events"], (r["control_events"], exp["control_events"])
    assert r["parse_failures"] == exp["parse_failures"]
    assert r["duplicates_removed"] == exp["duplicates_removed"]
    assert r["prefilter_id_mismatch"] == 0
    assert r["repos_matched_by_name_only"] == exp["repos_matched_by_name_only"]
    assert r["event_types"] == exp["types"], (r["event_types"], exp["types"])
    assert abs(r["bot_share"] - exp["bot_events"] / exp["silver_events"]) < 1e-3
    assert r["prefilter_keep_share"] < 0.2, "prefilter should drop the noise"

    n = results["nopre"]
    for k in ("silver_events", "control_events", "event_types", "bot_share", "parse_failures"):
        assert n[k] == r[k], f"prefilter changed {k}: {n[k]} vs {r[k]}"

    # ---- spot-check the Silver rows themselves
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.master("local[2]").getOrCreate()
    ev = spark.read.parquet(str(TMP / "silver_pre/events"))
    pr = ev.filter("type = 'PullRequestEvent' AND pr_merged").first()
    assert pr.control_actor_login == "right9ctrl" and pr.actor_login == "alice", pr
    m = ev.filter("type = 'MemberEvent'").first()
    assert m.member_login == "right9ctrl" and m.is_control and m.payload_json, m
    assert ev.filter("repo_name = 'dominictarr/event-stream-old'").count() == 3  # rename kept via id
    assert ev.filter("type = 'CreateEvent' AND ref_type = 'branch' AND is_control").count() == 0
    txt = spark.read.parquet(str(TMP / "silver_pre/issue_text"))
    assert txt.count() == exp["issue_text_rows"], txt.count()
    assert max(len(x.body) for x in txt.collect()) <= 8000
    assert {r.month for r in ev.select("month").distinct().collect()} == {"2018-09"}
    n_sep = ev.count()

    # ---- a later run must not overwrite an earlier run's month: the Oct 1 00h file
    # holds one event created Sep 30 23:59:59 (spillover) and one created in October
    import gzip
    oct_dir = TMP / "bronze_oct/2018/10"
    oct_dir.mkdir(parents=True)
    def line(i, ts):
        return json.dumps({"id": str(i), "type": "WatchEvent", "actor": {"id": 5, "login": "alice"},
                           "repo": {"id": 1001, "name": "dominictarr/event-stream"},
                           "payload": {"action": "started"}, "public": True, "created_at": ts},
                          separators=(",", ":"))
    (oct_dir / "2018-10-01-0.json.gz").write_bytes(gzip.compress(
        (line(8100000001, "2018-09-30T23:59:59Z") + "\n" + line(8100000002, "2018-10-01T00:00:05Z") + "\n").encode()))
    run(PY, ROOT / "pipeline/02_silver_events.py", "--bronze", f"{oct_dir}/*.json.gz",
        "--targets", TMP / "fx/target_repos.csv", "--out", TMP / "silver_pre", "--run-id", "oct")
    o = checks(TMP / "silver_pre/_checks/oct")
    assert o["spill_events"] == 1 and o["months_written"] == ["2018-10", "2018-10"], o
    ev2 = spark.read.parquet(str(TMP / "silver_pre/events"))
    assert ev2.filter("month = '2018-09'").count() == n_sep, "Sep partition was overwritten"
    assert ev2.filter("month = '2018-10'").count() == 1
    sp = spark.read.parquet(str(TMP / "silver_pre/events_spill"))
    assert sp.count() == 1 and sp.first().month == "2018-09" and sp.first().run == "oct"
    spark.stop()
    print("\nALL LOCAL PIPELINE TESTS PASSED")


if __name__ == "__main__":
    main()
