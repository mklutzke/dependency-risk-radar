"""
Pipeline 01 - Land GH Archive hourly files into Bronze, exactly as downloaded.

For every hour in [--start, --end] (UTC, inclusive dates):
  download  https://data.gharchive.org/YYYY-MM-DD-H.json.gz
  store     <dest>/YYYY/MM/YYYY-MM-DD-H.json.gz   (bytes unchanged)
  record    one manifest row: hour, url, path, http_status, bytes, sha256,
            n_lines, fetched_at, seconds

The manifest is what the Bronze checks run against later:
  - every hour in the window appears exactly once with status 200 or 404
  - lines Spark reads per file == n_lines recorded here

Idempotent: hours already in a manifest with status 200 or 404 are skipped,
so a crashed or partial run can simply be rerun.

Run it close to the bucket (Cloud Shell, or as a Job on the GKE cluster), not
over home Wi-Fi: a month of 2018 is tens of GB.

Usage:
  # local smoke test (no cloud):
  python pipeline/01_land_gharchive.py --start 2018-09-04 --end 2018-09-04 \
      --dest data/bronze/gharchive --hours 5,6,7
  # Cloud Shell / GKE:
  python pipeline/01_land_gharchive.py --start 2018-09-01 --end 2018-09-30 \
      --dest gs://$BUCKET/bronze/gharchive --workers 16

Writing to gs:// needs `pip install google-cloud-storage` and Application
Default Credentials (Cloud Shell and GKE nodes have them; no key files).
"""
import argparse
import csv
import hashlib
import io
import os
import shutil
import sys
import tempfile
import time
import urllib.error
import urllib.request
import zlib
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone

DEFAULT_SOURCE = "https://data.gharchive.org/{hour}.json.gz"
MANIFEST_FIELDS = ["hour", "source_url", "path", "http_status", "bytes", "sha256",
                   "n_lines", "fetched_at", "seconds"]
CHUNK = 1 << 20


# ---------------------------------------------------------------- storage
class Store:
    """Tiny wrapper so the same code writes to a local folder or gs://."""

    def __init__(self, dest):
        self.dest = dest.rstrip("/")
        self.gcs = self.dest.startswith("gs://")
        if self.gcs:
            from google.cloud import storage  # lazy: not needed for local runs
            bucket, _, prefix = self.dest[5:].partition("/")
            self.bucket = storage.Client().bucket(bucket)
            self.prefix = prefix

    def path(self, rel):
        return f"{self.dest}/{rel}"

    def put_file(self, local, rel, content_type="application/gzip", metadata=None):
        if self.gcs:
            blob = self.bucket.blob(f"{self.prefix}/{rel}")
            blob.metadata = metadata or {}
            blob.upload_from_filename(local, content_type=content_type)
        else:
            out = self.path(rel)
            os.makedirs(os.path.dirname(out), exist_ok=True)
            shutil.move(local, out)

    def put_text(self, text, rel):
        if self.gcs:
            self.bucket.blob(f"{self.prefix}/{rel}").upload_from_string(text, "text/csv")
        else:
            out = self.path(rel)
            os.makedirs(os.path.dirname(out), exist_ok=True)
            with open(out, "w", encoding="utf-8", newline="") as fh:
                fh.write(text)

    def read_manifests(self):
        """Return {hour: row} for every row in <dest>/_manifest/*.csv."""
        rows = {}
        if self.gcs:
            texts = [b.download_as_text() for b in
                     self.bucket.list_blobs(prefix=f"{self.prefix}/_manifest/")
                     if b.name.endswith(".csv")]
        else:
            d = self.path("_manifest")
            texts = [open(os.path.join(d, f), encoding="utf-8").read()
                     for f in sorted(os.listdir(d)) if f.endswith(".csv")] if os.path.isdir(d) else []
        for t in texts:
            for r in csv.DictReader(io.StringIO(t)):
                rows[r["hour"]] = r
        return rows


# ---------------------------------------------------------------- helpers
def hours_between(start, end, only_hours=None):
    d = start
    while d <= end:
        for h in (only_hours if only_hours is not None else range(24)):
            yield f"{d.isoformat()}-{h}"  # GH Archive: no leading zero on the hour
        d += timedelta(days=1)


def count_gzip_lines(path):
    """Count lines in a (possibly multi-member) gzip file without loading it."""
    n, last = 0, b"\n"
    with open(path, "rb") as fh:
        d = zlib.decompressobj(16 + zlib.MAX_WBITS)
        while True:
            buf = fh.read(CHUNK)
            if not buf:
                break
            while buf:
                out = d.decompress(buf)
                if out:
                    n += out.count(b"\n")
                    last = out[-1:]
                if d.eof:  # start of the next gzip member
                    buf = d.unused_data
                    d = zlib.decompressobj(16 + zlib.MAX_WBITS)
                else:
                    buf = b""
    return n + (0 if last == b"\n" else 1)


def land_one(hour, source_tpl, store, retries=3):
    url = source_tpl.format(hour=hour)
    rel = f"{hour[0:4]}/{hour[5:7]}/{hour}.json.gz"
    t0 = time.time()
    row = {"hour": hour, "source_url": url, "path": store.path(rel), "http_status": "",
           "bytes": "", "sha256": "", "n_lines": "", "fetched_at": "", "seconds": ""}
    for attempt in range(1, retries + 1):
        tmp = None
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "dependency-risk-radar (course project)"})
            with urllib.request.urlopen(req, timeout=120) as resp:
                fd, tmp = tempfile.mkstemp(suffix=".json.gz")
                h, size = hashlib.sha256(), 0
                with os.fdopen(fd, "wb") as out:
                    while True:
                        buf = resp.read(CHUNK)
                        if not buf:
                            break
                        h.update(buf)
                        size += len(buf)
                        out.write(buf)
            n_lines = count_gzip_lines(tmp)
            sha = h.hexdigest()
            store.put_file(tmp, rel, metadata={"sha256": sha, "n_lines": str(n_lines)})
            row.update(http_status=200, bytes=size, sha256=sha, n_lines=n_lines)
            break
        except urllib.error.HTTPError as e:
            row["http_status"] = e.code
            if e.code == 404:  # the hour does not exist in the archive (missing value)
                break
        except urllib.error.URLError as e:
            if isinstance(e.reason, FileNotFoundError):  # file:// sources in tests
                row["http_status"] = 404
                break
            row["http_status"] = f"error:{type(e.reason).__name__}"
        except Exception as e:  # timeouts, resets, corrupt gzip
            row["http_status"] = f"error:{type(e).__name__}"
        finally:
            if tmp and os.path.exists(tmp):
                os.remove(tmp)
        time.sleep(2 ** attempt)
    row["fetched_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    row["seconds"] = round(time.time() - t0, 2)
    return row


# ---------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True, type=date.fromisoformat)
    ap.add_argument("--end", required=True, type=date.fromisoformat)
    ap.add_argument("--dest", required=True, help="local folder or gs://bucket/prefix")
    ap.add_argument("--source", default=DEFAULT_SOURCE, help="URL template with {hour}")
    ap.add_argument("--hours", default=None, help="comma list of hours (smoke tests), e.g. 5,6,7")
    ap.add_argument("--workers", type=int, default=8)
    args = ap.parse_args()

    only = [int(x) for x in args.hours.split(",")] if args.hours else None
    store = Store(args.dest)
    done = {h for h, r in store.read_manifests().items() if r["http_status"] in ("200", "404")}
    window = list(hours_between(args.start, args.end, only))
    todo = [h for h in window if h not in done]
    print(f"hours in window: {len(window):,}  already landed: {len(window) - len(todo):,}"
          f"  to fetch: {len(todo):,}", flush=True)
    if not todo:
        return

    rows, t0, total = [], time.time(), 0
    with ThreadPoolExecutor(args.workers) as ex:
        futs = [ex.submit(land_one, h, args.source, store) for h in todo]
        for i, f in enumerate(as_completed(futs), 1):
            r = f.result()
            rows.append(r)
            total += int(r["bytes"] or 0)
            if i % 24 == 0 or i == len(todo):
                el = time.time() - t0
                print(f"  {i:,}/{len(todo):,}  {total / 1e9:.2f} GB  {total / 1e6 / el:.1f} MB/s", flush=True)

    rows.sort(key=lambda r: r["hour"])
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=MANIFEST_FIELDS)
    w.writeheader()
    w.writerows(rows)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    store.put_text(buf.getvalue(), f"_manifest/manifest_{args.start}_{args.end}_{stamp}.csv")

    ok = [r for r in rows if r["http_status"] == 200]
    missing = [r["hour"] for r in rows if r["http_status"] == 404]
    failed = [r["hour"] for r in rows if r["http_status"] not in (200, 404)]
    el = time.time() - t0
    print(f"landed {len(ok):,} files, {total / 1e9:.2f} GB, "
          f"{sum(int(r['n_lines']) for r in ok):,} lines in {el / 60:.1f} min "
          f"({total / 1e6 / max(el, 1e-9):.1f} MB/s)")
    if ok:
        print(f"  avg file {total / len(ok) / 1e6:.1f} MB -> {total / len(ok) * 8760 / 1e9:.0f} GB per year at this rate")
    print(f"  404 (missing in archive): {len(missing)} {missing[:10]}")
    if failed:
        print(f"  FAILED (rerun to retry): {len(failed)} {failed[:10]}")
        sys.exit(1)


if __name__ == "__main__":
    main()
