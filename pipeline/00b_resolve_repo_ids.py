"""
Pipeline 00b - Resolve each target repo's stable GitHub id (repo.id).

GH Archive events carry repo.name AS IT WAS at event time, and 13% of active
repos were renamed or transferred between 2018 and 2024 (EDA 1). npm links give
today's name. Keying Silver on the numeric id fixes that, so this step asks the
GitHub GraphQL API for every target:

  databaseId          -> repo_id (same number as GH Archive's repo.id)
  nameWithOwner       -> current name; differs from the npm link = renamed/moved
  isArchived, pushedAt-> splits "silent in GH Archive" into dormant vs. archive gap
  not found           -> deleted / private / bad npm link

Reads and rewrites data/target_repos.csv (from pipeline/00), adding columns.

Needs a GitHub token in the environment, read-only, no scopes required:
  export GITHUB_TOKEN=...   (set it yourself; it is never printed or saved)
  python pipeline/00b_resolve_repo_ids.py
GraphQL allows 5,000 points/hour; 100 repos per query -> ~100 queries total.
"""
import csv
import json
import os
import sys
import time
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
PATH = ROOT / "data/target_repos.csv"
API = "https://api.github.com/graphql"
BATCH = 100
FIELDS = "databaseId nameWithOwner isArchived isFork pushedAt"


def gql_query(names):
    parts = []
    for i, full in enumerate(names):
        owner, _, name = full.partition("/")
        parts.append(f'r{i}: repository(owner: {json.dumps(owner)}, name: {json.dumps(name)}) {{ {FIELDS} }}')
    return "query {\n" + "\n".join(parts) + "\nrateLimit { remaining resetAt }\n}"


def resolve_batch(session, names):
    """Return {requested_name: dict or None}. Missing repos come back as null + an error."""
    for attempt in range(4):
        r = session.post(API, json={"query": gql_query(names)}, timeout=60)
        if r.status_code in (502, 503, 504) or (r.status_code == 403 and "rate" in r.text.lower()):
            time.sleep(10 * (attempt + 1))
            continue
        r.raise_for_status()
        data = r.json().get("data") or {}
        return {n: data.get(f"r{i}") for i, n in enumerate(names)}, (data.get("rateLimit") or {})
    raise RuntimeError("GitHub API kept failing; rerun later")


def rest_fallback(session, name):
    """REST follows renames with a redirect; use it for GraphQL misses."""
    r = session.get(f"https://api.github.com/repos/{name}", timeout=30)
    if r.status_code != 200:
        return None
    j = r.json()
    return {"databaseId": j["id"], "nameWithOwner": j["full_name"], "isArchived": j["archived"],
            "isFork": j["fork"], "pushedAt": j["pushed_at"]}


def main():
    token = os.environ.get("GITHUB_TOKEN")
    if not token:
        sys.exit("Set GITHUB_TOKEN in your environment first (read-only token, no scopes).")
    rows = list(csv.DictReader(open(PATH, encoding="utf-8")))
    todo = [r["repo_name"] for r in rows if not r.get("repo_id")]
    print(f"{len(rows):,} target repos, {len(todo):,} without an id yet", flush=True)

    s = requests.Session()
    s.headers.update({"Authorization": f"bearer {token}", "User-Agent": "dependency-risk-radar"})
    found = {}
    for b in range(0, len(todo), BATCH):
        res, rl = resolve_batch(s, todo[b:b + BATCH])
        found.update(res)
        print(f"  {min(b + BATCH, len(todo)):,}/{len(todo):,}  rate left: {rl.get('remaining')}", flush=True)
    misses = [n for n, v in found.items() if v is None]
    print(f"GraphQL misses: {len(misses):,}; trying REST (follows renames)", flush=True)
    for n in misses:
        found[n] = rest_fallback(s, n)

    stats = {"resolved": 0, "renamed_or_moved": 0, "not_found": 0, "archived": 0}
    for r in rows:
        v = found.get(r["repo_name"]) if not r.get("repo_id") else None
        if r.get("repo_id"):
            stats["resolved"] += 1
            continue
        if v is None:
            r.update(repo_id="", current_name="", status="not_found")
            stats["not_found"] += 1
            continue
        renamed = v["nameWithOwner"].lower() != r["repo_name"].lower()
        r.update(repo_id=v["databaseId"], current_name=v["nameWithOwner"].lower(),
                 status="renamed_or_moved" if renamed else "ok",
                 archived=v["isArchived"], fork=v["isFork"], pushed_at=v["pushedAt"])
        stats["resolved"] += 1
        stats["renamed_or_moved"] += renamed
        stats["archived"] += bool(v["isArchived"])

    fields = ["repo_id", "repo_name", "current_name", "status", "archived", "fork", "pushed_at",
              "n_packages", "best_download_rank"]
    with open(PATH, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
    # several npm links can resolve to the same repo after a rename
    ids = [r["repo_id"] for r in rows if r.get("repo_id")]
    stats["distinct_repo_ids"] = len(set(map(str, ids)))
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
