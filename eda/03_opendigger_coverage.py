"""
EDA 03 - How complete is the OpenDigger mirror compared with GH Archive?

Both archives publish one gzipped JSON-lines file per hour in the same format.
For each sample hour this script streams the file from both (nothing is saved
to disk) and compares:

  volume        events per hour, and the event types the risk score needs
  overlap       event ids in both / only in one (does OpenDigger capture events
                GH Archive misses, or the same ones?)
  targets       events and control events on our 9,745 target repos
  payloads      are the fields Gold needs still filled in? (push size, merged
                flag and merged_by on closed PRs, member login, release tag)

GH Archive is also measured on a healthy 2024 baseline day, so "normal"
volume is on the same table. OpenDigger's archive only starts 2026-09-06.

Run in Cloud Shell (stdlib only, no installs; data/ is git-ignored):
  gcloud storage cp gs://$BUCKET/ref/target_repos.csv data/
  python3 eda/03_opendigger_coverage.py
  python3 eda/03_opendigger_coverage.py --hours 2026-12-07-3,2026-12-07-15   # custom sample

Outputs:
  data/opendigger_coverage_hours.csv    one row per hour x source
  data/opendigger_coverage_overlap.csv  one row per hour (both sources)
  data/opendigger_coverage_summary.json headline numbers for the slide
"""
import argparse
import csv
import gzip
import io
import json
import time
import urllib.error
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "data"
SOURCES = {
    "gharchive": "https://data.gharchive.org/{hour}.json.gz",
    # gharchive.open-digger.cn redirects here (checked Dec 10, 2026)
    "opendigger": "https://gharchive.open-digger.net/{hour}.json.gz",
}
BASELINE = ["2024-06-12-15"]          # healthy GH Archive, for scale
# one hour per date (15:00 UTC, a busy hour); OpenDigger hours are ~0.5 GB each
SAMPLE = [f"{d}-15" for d in ("2026-09-15", "2026-10-15", "2026-10-29", "2026-11-15", "2026-12-07")]


class CountingReader:
    """File-like wrapper that counts compressed bytes as gzip reads them."""
    def __init__(self, f):
        self.f, self.n = f, 0

    def read(self, size=-1):
        b = self.f.read(size)
        self.n += len(b)
        return b
KEY_TYPES = ["PushEvent", "PullRequestEvent", "MemberEvent", "ReleaseEvent", "CreateEvent",
             "IssuesEvent", "IssueCommentEvent", "WatchEvent", "ForkEvent"]
UA = "dependency-risk-radar coverage check (student project)"


def is_control(e):
    t, p = e.get("type"), e.get("payload") or {}
    if t == "PushEvent":
        return True
    if t == "PullRequestEvent":
        return p.get("action") == "closed" and bool((p.get("pull_request") or {}).get("merged"))
    if t == "MemberEvent":
        return p.get("action") == "added"
    if t == "ReleaseEvent":
        return p.get("action") == "published"
    if t == "CreateEvent":
        return p.get("ref_type") == "tag"
    return False


def measure(source, hour, targets):
    url = SOURCES[source].format(hour=hour)
    row = {"hour": hour, "source": source, "status": None, "bytes": 0, "events": 0, "parse_failures": 0,
           "target_events": 0, "target_control_events": 0, "seconds": 0.0}
    ids, tids, types = set(), set(), Counter()
    pay = Counter()
    t0 = time.time()
    resp = None
    try:
        req = urllib.request.Request(url, headers={"User-Agent": UA})
        resp = urllib.request.urlopen(req, timeout=300)   # follows redirects (.cn -> .net)
        row["status"] = getattr(resp, "status", None) or 200   # file:// (tests) has no status
        body = CountingReader(resp)
        # stream: decompress and parse while downloading, never hold the file
        # (an OpenDigger hour is ~0.5 GB compressed); handles multi-member gzip
        for line in gzip.GzipFile(fileobj=body):
            if not line.strip():
                continue
            try:
                e = json.loads(line)
            except ValueError:
                row["parse_failures"] += 1
                continue
            row["events"] += 1
            eid, t = str(e.get("id")), e.get("type")
            ids.add(eid)
            types[t] += 1
            p = e.get("payload") or {}
            if t == "PushEvent":
                pay["push"] += 1
                pay["push_size"] += p.get("size") is not None
                pay["push_commits"] += bool(p.get("commits"))
            elif t == "PullRequestEvent" and p.get("action") == "closed":
                pr = p.get("pull_request") or {}
                pay["pr_closed"] += 1
                pay["pr_closed_merged_flag"] += pr.get("merged") is not None
                if pr.get("merged"):
                    pay["pr_merged"] += 1
                    pay["pr_merged_by"] += bool((pr.get("merged_by") or {}).get("login"))
            elif t == "MemberEvent":
                pay["member"] += 1
                pay["member_login"] += bool((p.get("member") or {}).get("login"))
            elif t == "ReleaseEvent":
                pay["release"] += 1
                pay["release_tag"] += bool((p.get("release") or {}).get("tag_name"))
            rid = (e.get("repo") or {}).get("id")
            if rid is not None and int(rid) in targets:
                row["target_events"] += 1
                tids.add(eid)
                row["target_control_events"] += is_control(e)
        row["bytes"] = body.n
    except urllib.error.HTTPError as err:
        row["status"] = err.code
    except Exception as err:  # network, gzip, timeout: record and move on
        row["status"] = f"error: {type(err).__name__}: {err}"[:120]
    finally:
        if resp is not None:
            resp.close()
    row["seconds"] = round(time.time() - t0, 1)
    if True:  # progress: one line per file
        print(f"  {source:<10} {hour:<14} {row['status']} {row['events']:>9,} events "
              f"{row['bytes'] / 1e6:>7.0f} MB {row['seconds']:>6.0f} s", flush=True)
    row["distinct_ids"] = len(ids)
    for k in KEY_TYPES:
        row[k] = types.get(k, 0)
    share = lambda a, b: round(pay[a] / pay[b], 3) if pay[b] else None  # noqa: E731
    row.update({
        "push_with_size": share("push_size", "push"),
        "push_with_commits": share("push_commits", "push"),
        "pr_closed_with_merged_flag": share("pr_closed_merged_flag", "pr_closed"),
        "pr_merged_with_merged_by": share("pr_merged_by", "pr_merged"),
        "member_with_login": share("member_login", "member"),
        "release_with_tag": share("release_tag", "release"),
    })
    return row, ids, tids


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--hours", default=None, help="comma list of YYYY-MM-DD-H (default: built-in sample)")
    ap.add_argument("--targets", default=str(OUT / "target_repos.csv"))
    ap.add_argument("--gharchive", default=SOURCES["gharchive"], help="URL template with {hour}")
    ap.add_argument("--opendigger", default=SOURCES["opendigger"], help="URL template with {hour}")
    ap.add_argument("--no-baseline", action="store_true")
    ap.add_argument("--out", default=str(OUT), help="folder for the output files")
    args = ap.parse_args()
    SOURCES.update(gharchive=args.gharchive, opendigger=args.opendigger)
    out = Path(args.out)

    with open(args.targets, newline="", encoding="utf-8") as fh:
        targets = {int(r["repo_id"]) for r in csv.DictReader(fh) if r.get("repo_id")}
    print(f"targets: {len(targets):,} repo ids", flush=True)

    hours = args.hours.split(",") if args.hours else SAMPLE
    jobs = [(s, h) for h in hours for s in SOURCES]
    if not args.no_baseline and not args.hours:
        jobs = [("gharchive", h) for h in BASELINE] + jobs

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda j: measure(j[0], j[1], targets), jobs))

    rows = [r for r, _, _ in results]
    by = {(r["source"], r["hour"]): (r, ids, tids) for r, ids, tids in results}
    overlap = []
    for h in hours:
        if ("gharchive", h) not in by or ("opendigger", h) not in by:
            continue
        (ga, gi, gt), (od, oi, ot) = by[("gharchive", h)], by[("opendigger", h)]
        if ga["status"] != 200 or od["status"] != 200:
            continue
        union = gi | oi
        overlap.append({
            "hour": h, "gharchive": len(gi), "opendigger": len(oi), "both": len(gi & oi),
            "only_gharchive": len(gi - oi), "only_opendigger": len(oi - gi),
            "union": len(union), "gharchive_share_of_union": round(len(gi) / len(union), 3) if union else None,
            "opendigger_share_of_union": round(len(oi) / len(union), 3) if union else None,
            "target_gharchive": len(gt), "target_opendigger": len(ot), "target_both": len(gt & ot),
            "target_union": len(gt | ot),
        })

    out.mkdir(parents=True, exist_ok=True)
    cols = list(rows[0].keys())
    with open(out / "opendigger_coverage_hours.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=cols)
        w.writeheader()
        w.writerows(rows)
    if overlap:
        with open(out / "opendigger_coverage_overlap.csv", "w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=list(overlap[0].keys()))
            w.writeheader()
            w.writerows(overlap)

    ok = lambda s: [r for r in rows if r["source"] == s and r["status"] == 200 and r["hour"] in hours]  # noqa: E731
    avg = lambda rs, k: round(sum(r[k] for r in rs) / len(rs), 1) if rs else None  # noqa: E731
    base = [r for r in rows if r["hour"] in BASELINE and r["status"] == 200]
    summary = {
        "hours_sampled": hours,
        "status": {f"{r['source']} {r['hour']}": r["status"] for r in rows if r["status"] != 200},
        "baseline_2024_events_per_hour": avg(base, "events"),
        "baseline_2024_target_events_per_hour": avg(base, "target_events"),
        "gharchive_events_per_hour": avg(ok("gharchive"), "events"),
        "opendigger_events_per_hour": avg(ok("opendigger"), "events"),
        "gharchive_target_events_per_hour": avg(ok("gharchive"), "target_events"),
        "opendigger_target_events_per_hour": avg(ok("opendigger"), "target_events"),
        "gharchive_target_control_per_hour": avg(ok("gharchive"), "target_control_events"),
        "opendigger_target_control_per_hour": avg(ok("opendigger"), "target_control_events"),
        "overlap_mean": {k: round(sum(o[k] for o in overlap) / len(overlap), 3)
                         for k in ("gharchive_share_of_union", "opendigger_share_of_union")} if overlap else None,
        "payloads_opendigger": {k: avg([r for r in ok("opendigger") if r[k] is not None], k)
                                for k in ("push_with_size", "push_with_commits", "pr_closed_with_merged_flag",
                                          "pr_merged_with_merged_by", "member_with_login", "release_with_tag")},
        "payloads_baseline_2024": {k: avg([r for r in base if r[k] is not None], k)
                                   for k in ("push_with_size", "push_with_commits", "pr_merged_with_merged_by")},
    }
    (out / "opendigger_coverage_summary.json").write_text(json.dumps(summary, indent=2))

    print(f"\n{'hour':<14} {'source':<11} {'status':<7} {'events':>8} {'push':>6} {'target':>7} {'t_ctrl':>7}")
    for r in sorted(rows, key=lambda r: (r["hour"], r["source"])):
        print(f"{r['hour']:<14} {r['source']:<11} {str(r['status'])[:7]:<7} {r['events']:>8} "
              f"{r['PushEvent']:>6} {r['target_events']:>7} {r['target_control_events']:>7}")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
