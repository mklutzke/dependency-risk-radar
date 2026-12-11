"""
Pipeline 06 - Live layer, step 1: OpenDigger hourly files -> small target-repo files.

OpenDigger publishes one GH Archive-compatible file per hour (~400-500 MB gz,
~600k events; measured in eda/03). This script keeps only the events on our
target repos (~5k per hour) and hands them to the streaming job (pipeline/07)
as one JSON-lines file per hour.

Two steps, so a replay never waits on downloads:

  fetch   download + filter hours into <out>/staged/   (~1 min per hour)
  replay  move staged files into <out>/inbox/ one at a time, --pace seconds
          apart. pipeline/07 watches inbox/ with Spark Structured Streaming.

  # the last 24 published hours, then stream them
  python3 pipeline/06_live_poll.py fetch --last 24
  python3 pipeline/06_live_poll.py replay --pace 8

(A --follow mode for the live run, waiting for each new hour, can be added on
top of fetch + replay without changing pipeline/07.)

Filtering: the same top-level repo regex as Silver (pipeline/02) on raw bytes;
lines the regex can't read are JSON-parsed instead, and every kept line is
parsed once to confirm its top-level repo.id is a target. So the output is
exact even if OpenDigger's key order or spacing differs from GH Archive's.
Stdlib only (Cloud Shell has it); writes are atomic (temp file + rename),
because Spark's file source must never see a half-written file.

Outputs (<out> defaults to live/, git-ignored):
  staged/YYYY-MM-DD-H.jsonl   raw event lines for target repos, unchanged
  staged/_fetch_log.jsonl     one line per hour: bytes, lines, kept, checks
  inbox/YYYY-MM-DD-H.jsonl    what pipeline/07 has been given so far
"""
import argparse
import csv
import gzip
import json
import os
import re
import shutil
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE = "https://gharchive.open-digger.net/{hour}.json.gz"
# Same pattern as REPO_RE in pipeline/02 (tests check they agree), on bytes and
# tolerant of whitespace. Requires "name" right after "id", which nested repos
# in PR payloads ({"id", "url", "name"}) don't have.
REPO_RX = re.compile(rb'"repo":\s*\{\s*"id":\s*(\d+)\s*,\s*"name"')
UA = "dependency-risk-radar live layer (student project)"


def hour_str(dt):
    return f"{dt:%Y-%m-%d}-{dt.hour}"


def parse_hour(h):
    d, hh = h[:10], int(h[11:])
    return datetime.strptime(d, "%Y-%m-%d").replace(hour=hh, tzinfo=timezone.utc)


def available(url):
    """True if the hour exists (HEAD, follows redirects; file:// for tests)."""
    if url.startswith("file://"):
        return Path(url[7:]).exists()
    try:
        req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": UA})
        with urllib.request.urlopen(req, timeout=30) as r:
            return (getattr(r, "status", 200) or 200) == 200
    except (urllib.error.URLError, TimeoutError):
        return False


def latest_hours(source, n, now=None, max_back=48):
    """The n most recent published hours, oldest first."""
    t = (now or datetime.now(timezone.utc)).replace(minute=0, second=0, microsecond=0)
    for _ in range(max_back):  # OpenDigger publishes with a lag: walk back to the newest file
        if available(source.format(hour=hour_str(t))):
            return [hour_str(t - timedelta(hours=i)) for i in range(n - 1, -1, -1)]
        t -= timedelta(hours=1)
    raise SystemExit(f"no published hour found in the last {max_back} hours at {source}")


def top_repo_id(e):
    r = e.get("repo") or {}
    return int(r["id"]) if r.get("id") is not None else None


def filter_hour(source, hour, targets, staged):
    """Download one hour, keep target-repo lines, write staged/<hour>.jsonl atomically."""
    dest = staged / f"{hour}.jsonl"
    st = {"hour": hour, "status": None, "bytes": 0, "lines": 0, "kept": 0, "regex_no_match": 0,
          "kept_via_parse": 0, "regex_mismatch_dropped": 0, "parse_failures": 0}
    if dest.exists():
        st["status"] = "already staged"
        return st
    t0 = time.time()
    tmp = staged / f".{hour}.jsonl.tmp"
    resp = None
    try:
        resp = urllib.request.urlopen(urllib.request.Request(source.format(hour=hour),
                                                             headers={"User-Agent": UA}), timeout=300)
        st["status"] = getattr(resp, "status", None) or 200
        counter = _Counting(resp)
        with open(tmp, "wb") as out:
            for line in gzip.GzipFile(fileobj=counter):
                if not line.strip():
                    continue
                st["lines"] += 1
                m = REPO_RX.search(line)
                if m:
                    if int(m.group(1)) not in targets:
                        continue
                    try:  # confirm the match was the top-level repo
                        rid = top_repo_id(json.loads(line))
                    except ValueError:
                        st["parse_failures"] += 1
                        continue
                    if rid not in targets:
                        st["regex_mismatch_dropped"] += 1
                        continue
                else:
                    st["regex_no_match"] += 1
                    try:
                        rid = top_repo_id(json.loads(line))
                    except ValueError:
                        st["parse_failures"] += 1
                        continue
                    if rid not in targets:
                        continue
                    st["kept_via_parse"] += 1
                out.write(line if line.endswith(b"\n") else line + b"\n")
                st["kept"] += 1
        st["bytes"] = counter.n
        os.replace(tmp, dest)
    except urllib.error.HTTPError as err:
        st["status"] = err.code
    except Exception as err:  # network / gzip: record, leave nothing half-written
        st["status"] = f"error: {type(err).__name__}: {err}"[:160]
    finally:
        if resp is not None:
            resp.close()
        if tmp.exists():
            tmp.unlink()
    st["seconds"] = round(time.time() - t0, 1)
    return st


class _Counting:
    def __init__(self, f):
        self.f, self.n = f, 0

    def read(self, size=-1):
        b = self.f.read(size)
        self.n += len(b)
        return b


def load_targets(path):
    with open(path, newline="", encoding="utf-8") as fh:
        return {int(r["repo_id"]) for r in csv.DictReader(fh) if r.get("repo_id")}


def cmd_fetch(args):
    out = Path(args.out)
    staged = out / "staged"
    staged.mkdir(parents=True, exist_ok=True)
    targets = load_targets(args.targets)
    if args.hours:
        hours = args.hours.split(",")
    else:
        now = parse_hour(args.now) if args.now else None
        hours = latest_hours(args.source, args.last, now)
    print(f"targets: {len(targets):,} repo ids; hours: {hours[0]} .. {hours[-1]} ({len(hours)})", flush=True)
    ok = 0
    with open(staged / "_fetch_log.jsonl", "a", encoding="utf-8") as log:
        for h in hours:
            st = filter_hour(args.source, h, targets, staged)
            log.write(json.dumps(st) + "\n")
            log.flush()
            ok += st["status"] in (200, "already staged")
            print(f"  {h:<14} {str(st['status'])[:14]:<14} {st['lines']:>9,} lines -> {st['kept']:>6,} kept "
                  f"{st['bytes'] / 1e6:>6.0f} MB {st.get('seconds', 0):>5.0f} s"
                  + (f"  (regex no-match {st['regex_no_match']:,}, via parse {st['kept_via_parse']:,})"
                     if st["regex_no_match"] else ""), flush=True)
    print(f"staged {ok}/{len(hours)} hours in {staged}")
    if ok < len(hours):
        sys.exit(1)


def cmd_replay(args):
    out = Path(args.out)
    staged, inbox = out / "staged", out / "inbox"
    inbox.mkdir(parents=True, exist_ok=True)
    files = sorted((p for p in staged.glob("*.jsonl") if not p.name.startswith((".", "_"))),
                   key=lambda p: parse_hour(p.stem))
    todo = [p for p in files if not (inbox / p.name).exists()]
    print(f"replaying {len(todo)} of {len(files)} staged hours into {inbox}, every {args.pace}s", flush=True)
    for i, p in enumerate(todo):
        tmp = inbox / f".{p.name}.tmp"   # hidden: Spark's file source ignores dot-files
        shutil.copyfile(p, tmp)
        os.replace(tmp, inbox / p.name)
        n = sum(1 for _ in open(p, "rb"))
        print(f"  -> {p.name} ({n:,} events)", flush=True)
        if i < len(todo) - 1:
            time.sleep(args.pace)
    print("replay done")


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    f = sub.add_parser("fetch", help="download + filter hours into <out>/staged")
    f.add_argument("--last", type=int, default=24, help="the N most recent published hours")
    f.add_argument("--hours", default=None, help="explicit comma list of YYYY-MM-DD-H instead of --last")
    f.add_argument("--now", default=None, help="pretend the current hour is YYYY-MM-DD-H (tests)")
    f.add_argument("--source", default=SOURCE, help="URL template with {hour}")
    f.add_argument("--targets", default=str(ROOT / "data/target_repos.csv"))
    f.add_argument("--out", default=str(ROOT / "live"))
    r = sub.add_parser("replay", help="move staged hours into <out>/inbox for the stream")
    r.add_argument("--pace", type=float, default=8, help="seconds between files")
    r.add_argument("--out", default=str(ROOT / "live"))
    args = ap.parse_args()
    {"fetch": cmd_fetch, "replay": cmd_replay}[args.cmd](args)


if __name__ == "__main__":
    main()
