"""
Pipeline 07 - Live layer, step 2: Spark Structured Streaming over live/inbox.

Watches the folder pipeline/06 fills (one JSON-lines file per OpenDigger hour,
already filtered to target repos), one file per micro-batch, and raises alerts
from signals that need no recent GitHub history (Gold ends in 2019; see
docs/SCORING.md section 7):

  write_access        someone was given write access (MemberEvent added) on a
                      target repo                                     [medium]
  new_npm_publisher   a release or version tag on a target repo whose npm
                      version was published by someone who never published
                      that package before (vs. Gold's full npm history, to
                      Dec 2026) - the event-stream 3.3.5 pattern      [high]
  publisher_to_ci     the new publisher is CI (npm trusted publishing, e.g.
                      "GitHub Actions"): a move to CI, not a handoff   [info]
  release             the same check, publisher already known          [info]
  (accepted invitations are recorded with the invitee as the actor; those
  write_access alerts say "accepted")

Each alert carries context from Gold: the repo's best download rank, and how
long it had gone without control events at the end of the 2015-2019 history.
Merged PRs can't be used: GitHub now strips them from event payloads (eda/03).

Parsing reuses Silver's explicit schema and bot rule (pipeline/02), so the
live events are read exactly like the batch ones.

Sinks, per micro-batch (rerunning a batch overwrites its own files, so with the
checkpoint the output is exactly-once):
  <out>/alerts/batch-NNNNN.jsonl    alerts
  <out>/batches/batch-NNNNN.json    events, types, files, timings (demo ticker)
  MongoDB (optional): if $MONGODB_URI is set and pymongo is installed, alerts
  are upserted into drr.live_alerts and batch stats into drr.live_batches.

Usage (Cloud Shell; Gold copied to data/gold, see README):
  python3 pipeline/07_live_stream.py --idle-stop 120     # terminal 1: start the stream
  python3 pipeline/06_live_poll.py replay --pace 8       # terminal 2: feed it
Spark UI while it runs: Cloud Shell "Web preview" on port 4040.
"""
import argparse
import hashlib
import importlib.util
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("silver02", Path(__file__).with_name("02_silver_events.py"))
_silver = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_silver)
SCHEMA, JSON_OPTS, BOT_RE = _silver.SCHEMA, _silver.JSON_OPTS, _silver.BOT_RE
NPM = "https://registry.npmjs.org"
UA = "dependency-risk-radar live layer (student project)"
VERSION_RX = re.compile(r"^\d+\.\d+(\.\d+)?([-+].*)?$")
# npm "trusted publishing": versions published from CI (OIDC), not from a person's
# account. Switching to it is a security improvement, not a handoff, but the first
# CI-published version looks like a new publisher (seen in the first live replay).
CI_PUBLISHER_RX = re.compile(r"^(github actions|github-actions(\[bot\])?|gitlab( ci)?|.*\[bot\])$", re.I)


def is_ci_publisher(user):
    name, email = (user.get("name") or ""), (user.get("email") or "")
    return bool(CI_PUBLISHER_RX.match(name.strip())) or "oidc" in email.lower()


# ---------------------------------------------------------------- static context from Gold
def load_context(spark, gold):
    pk = (spark.read.parquet(f"{gold}/dim_package").where("repo_id IS NOT NULL")
               .select("repo_id", "package", "download_rank").collect())
    pkgs, rank = {}, {}
    for r in pk:
        pkgs.setdefault(r.repo_id, []).append((r.download_rank if r.download_rank is not None else 10 ** 9,
                                               r.package))
        if r.download_rank is not None:
            rank[r.repo_id] = min(rank.get(r.repo_id, r.download_rank), r.download_rank)
    pkgs = {k: [p for _, p in sorted(v)] for k, v in pkgs.items()}

    rel = spark.read.parquet(f"{gold}/fact_package_release")
    known = {}
    for r in rel.where("publisher IS NOT NULL").select("package", "publisher").distinct().collect():
        known.setdefault(r.package, set()).add(r.publisher.lower())
    last_maint = {r.package: r.nm for r in rel.groupBy("package").agg(
        F.max_by("n_maintainers", "published_at").alias("nm")).collect()}

    fm = spark.read.parquet(f"{gold}/fact_repo_month")
    ctx = {r.repo_id: {"gold_last_month": r.s.month,
                       "months_without_control_at_gold_end": r.s.months_since_last_control,
                       "months_without_events_at_gold_end": r.s.months_since_last_event}
           for r in fm.groupBy("repo_id").agg(F.max_by(
               F.struct("month", "months_since_last_control", "months_since_last_event"), "month_sk").alias("s")
           ).collect()}
    return {"pkgs": pkgs, "rank": rank, "known": known, "last_maint": last_maint, "ctx": ctx}


# ---------------------------------------------------------------- npm
def npm_version(base, pkg, version):
    """The registry's document for one version, or None if it isn't published."""
    url = f"{base}/{urllib.parse.quote(pkg, safe='@')}/{urllib.parse.quote(version)}"
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=20) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as err:
        if err.code == 404:
            return None
        raise
    except urllib.error.URLError:   # file:// in tests: missing file = not published
        if base.startswith("file:"):
            return None
        raise


def tag_candidates(tag, pkgs):
    """(package, version) pairs a release/tag name could refer to."""
    t = (tag or "").removeprefix("refs/tags/")
    if "@" in t[1:]:                                   # changesets style: pkg@1.2.3, @scope/pkg@1.2.3
        i = t.rindex("@")
        name, ver = t[:i], t[i + 1:].lstrip("vV")
        return [(name, ver)] if name in pkgs and VERSION_RX.match(ver) else []
    ver = t[1:] if t[:1] in "vV" else t
    if not VERSION_RX.match(ver):
        return []
    return [(p, ver) for p in pkgs[:3]]                # repo-wide tag: its 3 most-used packages


# ---------------------------------------------------------------- per micro-batch
class Processor:
    def __init__(self, c, out, npm_base, mongo):
        self.c, self.out, self.npm, self.mongo = c, Path(out), npm_base, mongo
        (self.out / "alerts").mkdir(parents=True, exist_ok=True)
        (self.out / "batches").mkdir(parents=True, exist_ok=True)
        # first batch id in which a publisher / version was seen, so a re-run of
        # the same batch gives the same alerts
        self.pub_seen, self.ver_seen = {}, {}
        self.last_rows_at = time.time()

    def _alert(self, kind, severity, e, summary, details, batch_id):
        key = f"{kind}|{e['repo_id']}|{details.get('package', '')}|{details.get('version', '')}|" \
              f"{details.get('member', '')}|{e['event_id'] if kind == 'write_access' else ''}"
        return {
            "_id": hashlib.sha1(key.encode()).hexdigest()[:16], "kind": kind, "severity": severity,
            "repo_id": e["repo_id"], "repo_name": e["repo_name"], "event_time": e["created_at"],
            "actor": e["actor_login"], "summary": summary, "details": details,
            "packages": self.c["pkgs"].get(e["repo_id"], [])[:5],
            "best_download_rank": self.c["rank"].get(e["repo_id"]),
            "context": self.c["ctx"].get(e["repo_id"], {}),
            "event_id": e["event_id"], "source_hour": e["source_hour"], "batch_id": batch_id,
            "detected_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }

    def __call__(self, df, batch_id):
        t0 = time.time()
        df = df.persist()
        n = df.count()
        if n:
            self.last_rows_at = time.time()
        types = {r["type"]: r["count"] for r in df.groupBy("type").count().collect()}
        hours = sorted(r[0] for r in df.select("source_hour").distinct().collect())
        cand = (df.where(((F.col("type") == "MemberEvent") & (F.col("action") == "added"))
                         | ((F.col("type") == "ReleaseEvent") & (F.col("action") == "published"))
                         | ((F.col("type") == "CreateEvent") & (F.col("ref_type") == "tag")))
                  .where(~F.col("is_bot"))
                  .orderBy("created_at").collect())
        alerts, npm_checked, npm_missing = [], 0, 0
        for r in cand:
            e = r.asDict()
            if e["type"] == "MemberEvent":
                # GitHub records an accepted invitation with the invitee as the actor
                self_accepted = (e["actor_login"] or "").lower() == (e["member_login"] or "").lower()
                summary = (f"{e['member_login']} accepted write access to {e['repo_name']}" if self_accepted
                           else f"{e['actor_login']} gave {e['member_login']} write access to {e['repo_name']}")
                alerts.append(self._alert("write_access", "medium", e, summary,
                                          {"member": e["member_login"], "self_accepted": self_accepted}, batch_id))
                continue
            tag = e["release_tag"] if e["type"] == "ReleaseEvent" else e["ref"]
            for pkg, ver in tag_candidates(tag, self.c["pkgs"].get(e["repo_id"], [])):
                vkey = (pkg, ver)
                if self.ver_seen.setdefault(vkey, batch_id) < batch_id:
                    continue                      # already handled in an earlier batch
                if any(a["details"].get("package") == pkg and a["details"].get("version") == ver
                       for a in alerts):
                    continue                      # ReleaseEvent + tag CreateEvent for the same version
                doc = npm_version(self.npm, pkg, ver)
                npm_checked += 1
                if not doc:
                    npm_missing += 1
                    continue
                npm_user = doc.get("_npmUser") or {}
                pub = (npm_user.get("name") or "").lower()
                maint = [m.get("name") for m in doc.get("maintainers") or [] if m.get("name")]
                known = pub in self.c["known"].get(pkg, set()) or \
                    self.pub_seen.get((pkg, pub), batch_id) < batch_id
                self.pub_seen.setdefault((pkg, pub), batch_id)
                det = {"package": pkg, "version": ver, "tag": tag, "publisher": pub,
                       "known_publishers": len(self.c["known"].get(pkg, set())),
                       "maintainers": len(maint), "maintainers_before": self.c["last_maint"].get(pkg),
                       "ci_publisher": is_ci_publisher(npm_user)}
                if not known and det["ci_publisher"]:
                    alerts.append(self._alert(
                        "publisher_to_ci", "info", e,
                        f"{pkg}@{ver} published from CI ({npm_user.get('name')}, trusted publishing) for the "
                        f"first time; before: {det['known_publishers']} known publisher(s)", det, batch_id))
                elif known:
                    alerts.append(self._alert("release", "info", e,
                                              f"{pkg}@{ver} published by {pub} (known publisher)", det, batch_id))
                else:
                    alerts.append(self._alert(
                        "new_npm_publisher", "high", e,
                        f"{pkg}@{ver} published by {pub}, who never published {pkg} before "
                        f"({det['known_publishers']} known publishers)", det, batch_id))
        stats = {"_id": f"batch-{batch_id:05d}", "batch_id": batch_id, "hours": hours, "events": n,
                 "types": dict(sorted(types.items(), key=lambda kv: -kv[1])),
                 "candidates": len(cand), "npm_checked": npm_checked, "npm_not_published": npm_missing,
                 "alerts": {k: sum(a["kind"] == k for a in alerts)
                            for k in ("new_npm_publisher", "write_access", "publisher_to_ci", "release")},
                 "seconds": round(time.time() - t0, 2),
                 "processed_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
        with open(self.out / "alerts" / f"batch-{batch_id:05d}.jsonl", "w", encoding="utf-8") as fh:
            for a in alerts:
                fh.write(json.dumps(a, default=str) + "\n")
        (self.out / "batches" / f"batch-{batch_id:05d}.json").write_text(json.dumps(stats, default=str) + "\n")
        if self.mongo is not None:
            db = self.mongo["drr"]
            for a in alerts:
                db.live_alerts.replace_one({"_id": a["_id"]}, a, upsert=True)
            db.live_batches.replace_one({"_id": stats["_id"]}, stats, upsert=True)
        df.unpersist()
        if n or alerts:
            print(f"[batch {batch_id}] {','.join(hours) or '-'}: {n:,} events, {len(cand)} candidates, "
                  f"{npm_checked} npm checks -> {stats['alerts']}", flush=True)
            for a in alerts:
                if a["severity"] != "info":
                    print(f"    {a['severity'].upper():<6} {a['summary']}", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--inbox", default=str(ROOT / "live/inbox"))
    ap.add_argument("--gold", default=str(ROOT / "data/gold"))
    ap.add_argument("--out", default=str(ROOT / "live"))
    ap.add_argument("--checkpoint", default=None, help="default <out>/_checkpoint")
    ap.add_argument("--npm", default=NPM, help="registry base URL (file:// in tests)")
    ap.add_argument("--trigger-seconds", type=int, default=5)
    ap.add_argument("--available-now", action="store_true", help="process what's in inbox, then stop")
    ap.add_argument("--idle-stop", type=int, default=0, help="stop after N seconds without new data (0 = never)")
    ap.add_argument("--no-mongo", action="store_true")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("drr-07-live").master(os.environ.get("SPARK_MASTER", "local[2]"))
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    ctx = load_context(spark, args.gold)
    print(f"context: {len(ctx['pkgs']):,} repos with packages, {len(ctx['known']):,} packages with "
          f"publisher history, {len(ctx['ctx']):,} repos with Gold history", flush=True)

    mongo = None
    if os.environ.get("MONGODB_URI") and not args.no_mongo:
        try:
            import pymongo
            mongo = pymongo.MongoClient(os.environ["MONGODB_URI"], serverSelectionTimeoutMS=10000)
            mongo.admin.command("ping")
            print("MongoDB: connected (drr.live_alerts, drr.live_batches)", flush=True)
        except Exception as err:   # never print the URI
            print(f"MongoDB: not used ({type(err).__name__}); writing files only", flush=True)
            mongo = None

    Path(args.inbox).mkdir(parents=True, exist_ok=True)
    raw = (spark.readStream.option("maxFilesPerTrigger", 1).text(args.inbox)
                .withColumn("source_hour", F.regexp_extract(F.input_file_name(), r"(\d{4}-\d{2}-\d{2}-\d{1,2})\.jsonl$", 1)))
    e = raw.withColumn("e", F.from_json("value", SCHEMA, JSON_OPTS))
    ev = e.select(
        F.col("e.id").alias("event_id"), F.col("e.type").alias("type"),
        F.col("e.created_at").alias("created_at"), F.col("e.actor.login").alias("actor_login"),
        F.col("e.repo.id").alias("repo_id"), F.col("e.repo.name").alias("repo_name"),
        F.col("e.payload.action").alias("action"), F.col("e.payload.ref_type").alias("ref_type"),
        F.col("e.payload.ref").alias("ref"), F.col("e.payload.member.login").alias("member_login"),
        F.col("e.payload.release.tag_name").alias("release_tag"),
        F.coalesce(F.col("e.actor.login"), F.lit("")).rlike(BOT_RE).alias("is_bot"),
        "source_hour",
    ).where(F.col("event_id").isNotNull() & F.col("repo_id").isNotNull())

    proc = Processor(ctx, args.out, args.npm.rstrip("/"), mongo)
    w = (ev.writeStream.foreachBatch(proc)
           .option("checkpointLocation", args.checkpoint or str(Path(args.out) / "_checkpoint")))
    w = w.trigger(availableNow=True) if args.available_now else \
        w.trigger(processingTime=f"{args.trigger_seconds} seconds")
    q = w.start()
    print(f"streaming from {args.inbox} (one file per micro-batch); Ctrl-C to stop", flush=True)
    try:
        while q.isActive:
            time.sleep(2)
            if args.idle_stop and time.time() - proc.last_rows_at > args.idle_stop:
                print(f"no new data for {args.idle_stop}s, stopping", flush=True)
                q.stop()
        q.awaitTermination()
    except KeyboardInterrupt:
        q.stop()
    spark.stop()


if __name__ == "__main__":
    main()
