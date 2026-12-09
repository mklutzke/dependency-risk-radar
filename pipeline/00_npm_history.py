"""
Pipeline 00 - npm registry: full version history for every high-impact package.

Extends eda/01 (which read only the LATEST manifest). For each package this
fetches the full packument and keeps, per version: publish time, publisher
(_npmUser) and maintainer count. That is fact_package_release, the live signal
that does not depend on GH Archive ("lean on npm publisher changes").

Outputs (data/ is git-ignored):
  data/npm_history_cache.jsonl  one compact record per package (resumable cache)
  data/npm_packages.csv         same columns as eda/01 (sql/duckdb/02 still works)
  data/npm_releases.csv         package, version, published_at, publisher, n_maintainers
  data/target_repos.csv         distinct GitHub repos to track: repo_id (blank until
                                pipeline/00b fills it), repo_name, n_packages, best_download_rank

Usage:
  python pipeline/00_npm_history.py --workers 8 --budget 500   # rerun until it prints the summary
  python pipeline/00_npm_history.py --top 50                   # quick test
Packuments can be large (typescript is ~16 MB compressed); keep --workers modest.
"""
import argparse
import csv
import importlib.util
import json
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "data"
OUT.mkdir(exist_ok=True)

# reuse the high-impact list loader and repo-URL parser from eda/01
_spec = importlib.util.spec_from_file_location("eda01", ROOT / "eda/01_npm_package_universe.py")
eda01 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(eda01)

SESSION = requests.Session()
SESSION.headers["User-Agent"] = "dependency-risk-radar (course project)"


def load_high_impact(version):
    """eda/01's loader, pinned to one npm-high-impact release so counts stay reproducible."""
    import io, re, tarfile
    meta = SESSION.get(f"{eda01.REGISTRY}/{eda01.HIGH_IMPACT_PKG}/{version}", timeout=30).json()
    tgz = SESSION.get(meta["dist"]["tarball"], timeout=60).content
    lists = {}
    with tarfile.open(fileobj=io.BytesIO(tgz)) as tf:
        for key in ("top", "top-download", "top-dependent"):
            src = tf.extractfile(f"package/lib/{key}.js").read().decode()
            lists[key] = re.findall(r"'([^']+)'", src)
    dl_rank = {n: i + 1 for i, n in enumerate(lists["top-download"])}
    return lists["top"], dl_rank, set(lists["top-dependent"]), meta["version"]


def fetch(name):
    url = f"{eda01.REGISTRY}/{name.replace('/', '%2F')}"
    err = "error: retries exhausted"
    for attempt in range(3):
        try:
            r = SESSION.get(url, timeout=120)
            if r.status_code == 429 or r.status_code >= 500:
                err = f"http {r.status_code}"
                time.sleep(2 ** attempt * 5)
                continue
            if r.status_code != 200:
                return {"package": name, "status": r.status_code}
            j = r.json()
            break
        except Exception as e:
            err = f"error: {type(e).__name__}"
            time.sleep(2 ** attempt)
    else:
        return {"package": name, "status": err}

    latest = (j.get("dist-tags") or {}).get("latest")
    versions = j.get("versions") or {}
    times = j.get("time") or {}
    lv = versions.get(latest) or {}
    host, gh, directory = eda01.parse_repo(lv.get("repository") or j.get("repository"))
    rel = []
    for v, doc in versions.items():
        rel.append([v, times.get(v), (doc.get("_npmUser") or {}).get("name"),
                    len(doc.get("maintainers") or [])])
    rel.sort(key=lambda x: x[1] or "")
    return {
        "package": name, "status": 200, "version": latest,
        "deprecated": bool(lv.get("deprecated")),
        "repo_host": host, "github_repo": gh, "repo_directory": directory,
        "n_maintainers": len(j.get("maintainers") or []),
        "publisher": (lv.get("_npmUser") or {}).get("name"),
        "created": times.get("created"), "modified": times.get("modified"),
        "unpublished": "unpublished" in times,
        "releases": rel,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--top", type=int, default=None)
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--budget", type=int, default=None, help="seconds; rerun to resume")
    ap.add_argument("--high-impact-version", default="1.13.0",
                    help="npm-high-impact release (1.13.0 = the one on the Week 8 slides)")
    args = ap.parse_args()

    names, dl_rank, dependents, hi_version = load_high_impact(args.high_impact_version)
    if args.top:
        names = names[: args.top]
    print(f"npm-high-impact {hi_version}: {len(names):,} packages")

    cache_path = OUT / "npm_history_cache.jsonl"
    cache = {}
    if cache_path.exists():
        for line in cache_path.read_text(encoding="utf-8").splitlines():
            r = json.loads(line)
            if r["status"] in (200, 404):  # 404 = gone from the registry; don't retry
                cache[r["package"]] = r
    todo = [n for n in names if n not in cache]
    print(f"  cached: {len(cache):,}  to fetch: {len(todo):,}", flush=True)

    start = time.time()
    with ThreadPoolExecutor(args.workers) as ex, open(cache_path, "a", encoding="utf-8") as fh:
        for b in range(0, len(todo), 200):
            if args.budget and time.time() - start > args.budget:
                print("  budget reached - rerun to resume")
                return
            for r in ex.map(fetch, todo[b:b + 200]):
                cache[r["package"]] = r
                fh.write(json.dumps(r, separators=(",", ":")) + "\n")
            fh.flush()
            print(f"  {min(b + 200, len(todo)):,}/{len(todo):,}  {time.time() - start:.0f}s", flush=True)

    rows = [dict(cache[n]) for n in names if n in cache]
    ok = [r for r in rows if r["status"] == 200]
    for r in rows:
        r["download_rank"] = dl_rank.get(r["package"])
        r["high_dependents"] = r["package"] in dependents
        r["scoped"] = r["package"].startswith("@")
    per_repo = Counter(r["github_repo"] for r in ok if r.get("github_repo"))
    for r in ok:
        r["pkgs_in_repo"] = per_repo.get(r.get("github_repo"), "")

    fields = ["package", "status", "version", "deprecated", "repo_host", "github_repo",
              "repo_directory", "pkgs_in_repo", "n_maintainers", "publisher",
              "download_rank", "high_dependents", "scoped"]
    rows.sort(key=lambda r: (r["download_rank"] or 10**9, r["package"]))
    with open(OUT / "npm_packages.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)

    n_rel = 0
    with open(OUT / "npm_releases.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["package", "version", "published_at", "publisher", "n_maintainers"])
        for r in ok:
            for v, t, pub, nm in r["releases"]:
                w.writerow([r["package"], v, t, pub, nm])
                n_rel += 1

    repos = defaultdict(lambda: {"n_packages": 0, "best_download_rank": None})
    for r in ok:
        if r.get("github_repo"):
            d = repos[r["github_repo"]]
            d["n_packages"] += 1
            rk = r["download_rank"]
            if rk and (d["best_download_rank"] is None or rk < d["best_download_rank"]):
                d["best_download_rank"] = rk
    tpath = OUT / "target_repos.csv"
    known = {}
    if tpath.exists():  # keep ids already resolved by pipeline/00b
        for t in csv.DictReader(open(tpath, encoding="utf-8")):
            known[t["repo_name"]] = t
    with open(tpath, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["repo_id", "repo_name", "n_packages", "best_download_rank"])
        for name, d in sorted(repos.items(), key=lambda kv: kv[1]["best_download_rank"] or 10**9):
            w.writerow([(known.get(name) or {}).get("repo_id", ""), name, d["n_packages"], d["best_download_rank"]])

    # headline: how often does the publisher of a release differ from the previous one?
    changes = sum(1 for r in ok for a, b in zip(r["releases"], r["releases"][1:])
                  if a[2] and b[2] and a[2] != b[2])
    summary = {
        "high_impact_version": hi_version,
        "packages_requested": len(names), "packages_fetched": len(ok),
        "fetch_failures": len(rows) - len(ok),
        "github_match_rate": round(sum(1 for r in ok if r.get("github_repo")) / max(len(ok), 1), 4),
        "distinct_github_repos": len(repos),
        "releases": n_rel,
        "releases_missing_publisher": sum(1 for r in ok for x in r["releases"] if not x[2]),
        "publisher_changes_between_consecutive_releases": changes,
        "single_maintainer_share": round(sum(1 for r in ok if r["n_maintainers"] == 1) / max(len(ok), 1), 4),
    }
    (OUT / "npm_history_summary.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
