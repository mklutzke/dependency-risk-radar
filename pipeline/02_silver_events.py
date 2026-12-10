"""
Pipeline 02 - Spark: Bronze (raw hourly .json.gz) -> Silver events for target repos.

One Spark task reads each hourly file (gzip is not splittable, so files are the
unit of parallelism). Per line:

  1. PREFILTER (cheap): regexp_extract the top-level "repo":{"id":N,"name":"..."}
     from the raw text and keep the line only if the id or name is a target
     (or if the regex found nothing, to be safe). Most lines are dropped here
     without ever being JSON-parsed.  --no-prefilter turns this off for timing.
  2. PARSE: from_json with an explicit schema (no inference), only the fields
     the model needs.
  3. FILTER again on the parsed repo.id / repo.name, flag bots, mark control
     events, dedupe on event id.

Outputs
  <out>/events/month=YYYY-MM/      silver.events (Parquet), only months of the input files
  <out>/events_spill/run=<run>/    events created in another month than the file that
                                   captured them (hour-boundary spillover). Kept apart so
                                   a run never overwrites another run's month; Gold unions
                                   and dedupes both.
  <out>/issue_text/month=YYYY-MM/  opened issues + PRs: title/body for Claude
  <out>/issue_text_spill/run=<run>/  same split for issue_text
  <out>/_checks/<run>.json         layer checks + timings (also printed)
  <out>/_checks/<run>_ids_from_names/  repo ids found only by name (feed back
                                   into the targets file)

Checks (fail loudly, never silently):
  bronze  lines Spark read == sum(n_lines) in the landing manifest
  bronze  every manifest hour (status 200) in the input was read
  silver  prefilter id == parsed repo.id on every kept row
  silver  event_id unique after dedupe; parse failures counted
  silver  bot share reported (EDA: ~25% on a 2024 day; lower pre-2019)

Usage (local):
  spark-submit pipeline/02_silver_events.py \
      --bronze "data/bronze/gharchive/2018/09/*.json.gz" \
      --manifest data/bronze/gharchive/_manifest \
      --targets data/target_repos.csv --out data/silver
Usage (GKE): same flags with gs:// paths; see infra/02.
"""
import argparse
import json
import re
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Observation
from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, LongType, StringType, StructField,
                               StructType)

# Top-level repo object. GH Archive (2015+) writes compact JSON with keys in the
# order id, type, actor, repo, payload, ... so the first match is the event's repo.
# The check "prefilter id == parsed id" proves this on every kept row.
REPO_RE = r'"repo":\{"id":(\d+),"name":"([^"]+)"'
HOUR_RE = r"(\d{4}-\d{2}-\d{2}-\d{1,2})\.json\.gz$"
# Bots: GitHub Apps end in [bot]; before ~2019 most bots were plain accounts.
BOT_RE = r"(?i)(\[bot\]$|(^|[-_])bot$|^(greenkeeper|greenkeeperio-bot|dependabot|renovate|snyk-bot|" \
         r"codecov|coveralls|travis|appveyor|semantic-release-bot|github-actions)\b)"
TEXT_MAX = 8000  # characters of issue/PR body kept for Claude


def s(*fields):
    return StructType([StructField(n, t) for n, t in fields])


USER = s(("id", LongType()), ("login", StringType()))
SCHEMA = s(
    ("id", StringType()),
    ("type", StringType()),
    ("actor", USER),
    ("repo", s(("id", LongType()), ("name", StringType()))),
    ("org", s(("login", StringType()),)),
    ("created_at", StringType()),
    ("payload", s(
        ("action", StringType()),
        ("ref", StringType()), ("ref_type", StringType()),
        ("size", LongType()), ("distinct_size", LongType()),
        ("member", USER),
        ("release", s(("tag_name", StringType()), ("prerelease", BooleanType()))),
        ("pull_request", s(("number", LongType()), ("merged", BooleanType()),
                           ("user", USER), ("merged_by", USER),
                           ("title", StringType()), ("body", StringType()))),
        ("issue", s(("number", LongType()), ("user", USER),
                    ("title", StringType()), ("body", StringType()),
                    ("pull_request", s(("url", StringType()),)))),
    )),
    # from_json in PERMISSIVE mode returns PARTIAL rows for malformed lines
    # (e.g. a truncated line still yields id + type). This column catches them.
    ("_corrupt_record", StringType()),
)
JSON_OPTS = {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"}


def read_targets(spark, path):
    df = spark.read.option("header", True).csv(path)
    cols = ["repo_id", "repo_name"] + (["current_name"] if "current_name" in df.columns else [])
    rows = df.select(*cols).collect()
    ids = sorted({int(r.repo_id) for r in rows if r.repo_id not in (None, "")})
    # match on the npm-linked name and, after 00b, the repo's current name too
    names = sorted({n.strip().lower() for r in rows for n in r[1:] if n})
    return ids, names


def write_or_clear(spark, df, n, path):
    """Write df to path if it has rows; otherwise delete path (a stale spill from an
    earlier run with the same id would otherwise linger)."""
    if n:
        df.write.mode("overwrite").parquet(path)
        return
    jp = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = jp.getFileSystem(spark._jsc.hadoopConfiguration())
    if fs.exists(jp):
        fs.delete(jp, True)


def write_text(spark, text, path):
    spark.createDataFrame([(text,)], "value string").coalesce(1).write.mode("overwrite").text(path)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bronze", required=True, nargs="+", help="glob(s) of hourly .json.gz files")
    ap.add_argument("--targets", required=True, help="CSV with repo_id (may be blank), repo_name")
    ap.add_argument("--out", required=True, help="Silver root (local or gs://)")
    ap.add_argument("--manifest", default=None, help="landing manifest folder, for Bronze checks")
    ap.add_argument("--no-prefilter", action="store_true", help="parse every line (for timing)")
    ap.add_argument("--run-id", default=datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("drr-02-silver")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    t0 = time.time()
    ids, names = read_targets(spark, args.targets)
    print(f"targets: {len(ids):,} repo ids, {len(names):,} repo names", flush=True)

    # ---- read Bronze: one row per line, remember the file it came from
    raw = (spark.read.text(args.bronze)
           .withColumn("_source_file", F.input_file_name())
           .withColumn("hour", F.regexp_extract("_source_file", HOUR_RE, 1)))
    files = raw.inputFiles()
    # sort by (date, hour as a number): as text, "2018-09-30-9" sorts after "...-23"
    hours_read = sorted({m.group(1) for m in (re.search(HOUR_RE, f) for f in files) if m},
                        key=lambda h: (h[:10], int(h[11:])))
    # Months this run may (over)write. Events created in another month (e.g. 23:59:59
    # on Dec 31, captured in the Jan 1 00h file) go to events_spill/ instead, so a
    # run never replaces a month partition written by another run.
    months_in = sorted({h[:7] for h in hours_read})
    obs_raw = Observation("bronze")
    raw = raw.observe(obs_raw, F.count(F.lit(1)).alias("lines_read"))

    # ---- 1. prefilter on raw text
    pre = (raw.withColumn("rx_id", F.regexp_extract("value", REPO_RE, 1))
              .withColumn("rx_name", F.lower(F.regexp_extract("value", REPO_RE, 2))))
    if not args.no_prefilter:
        pre = pre.filter((F.col("rx_id") == "")
                         | F.col("rx_id").cast("long").isin(ids)
                         | F.col("rx_name").isin(names))
    obs_pre = Observation("prefilter")
    pre = pre.observe(obs_pre,
                      F.count(F.lit(1)).alias("lines_kept"),
                      F.sum((F.col("rx_id") == "").cast("int")).alias("regex_no_match"))

    # ---- 2. parse with an explicit schema
    p = pre.withColumn("e", F.from_json("value", SCHEMA, JSON_OPTS))
    pl = "e.payload"
    ev = p.select(
        F.col("e.id").cast("long").alias("event_id"),
        F.col("e.type").alias("type"),
        F.to_timestamp("e.created_at").alias("created_at"),
        F.col("e.actor.id").alias("actor_id"),
        F.col("e.actor.login").alias("actor_login"),
        F.col("e.repo.id").alias("repo_id"),
        F.col("e.repo.name").alias("repo_name"),
        F.col("e.org.login").alias("org_login"),
        F.col(f"{pl}.action").alias("action"),
        F.col(f"{pl}.ref_type").alias("ref_type"),
        F.col(f"{pl}.ref").alias("ref"),
        F.col(f"{pl}.size").alias("push_size"),
        F.col(f"{pl}.distinct_size").alias("push_distinct_size"),
        F.col(f"{pl}.member.id").alias("member_id"),
        F.col(f"{pl}.member.login").alias("member_login"),
        F.col(f"{pl}.release.tag_name").alias("release_tag"),
        F.coalesce(F.col(f"{pl}.pull_request.number"), F.col(f"{pl}.issue.number")).alias("number"),
        F.col(f"{pl}.pull_request.merged").alias("pr_merged"),
        F.col(f"{pl}.pull_request.merged_by.id").alias("pr_merged_by_id"),
        F.col(f"{pl}.pull_request.merged_by.login").alias("pr_merged_by_login"),
        F.coalesce(F.col(f"{pl}.pull_request.user.login"), F.col(f"{pl}.issue.user.login")).alias("author_login"),
        F.col(f"{pl}.issue.pull_request.url").isNotNull().alias("issue_is_pr"),
        F.coalesce(F.col(f"{pl}.pull_request.title"), F.col(f"{pl}.issue.title")).alias("_title"),
        F.coalesce(F.col(f"{pl}.pull_request.body"), F.col(f"{pl}.issue.body")).alias("_body"),
        F.when(F.col("e.type").isin("MemberEvent", "ReleaseEvent"),
               F.get_json_object("value", "$.payload")).alias("payload_json"),
        F.col("e._corrupt_record").isNotNull().alias("_bad"),
        "rx_id", "hour", "_source_file",
    )

    # ---- 3. filter on parsed fields, enrich
    ev = ev.filter(F.col("repo_id").isin(ids) | F.lower("repo_name").isin(names) | F.col("_bad"))
    obs_parse = Observation("parse")
    ev = ev.observe(obs_parse,
                    F.count(F.lit(1)).alias("rows_parsed"),
                    F.sum((F.col("_bad") | F.col("event_id").isNull()).cast("int")).alias("parse_failures"),
                    F.sum(((F.col("rx_id") != "") & (F.col("rx_id").cast("long") != F.col("repo_id")))
                          .cast("int")).alias("prefilter_id_mismatch"))
    ev = ev.filter(~F.col("_bad") & F.col("event_id").isNotNull()).drop("_bad")

    is_control = (
        (F.col("type") == "PushEvent")
        | ((F.col("type") == "PullRequestEvent") & (F.col("action") == "closed") & F.col("pr_merged"))
        | ((F.col("type") == "MemberEvent") & (F.col("action") == "added"))
        | ((F.col("type") == "ReleaseEvent") & (F.col("action") == "published"))
        | ((F.col("type") == "CreateEvent") & (F.col("ref_type") == "tag"))
    )
    merged_pr = (F.col("type") == "PullRequestEvent") & F.col("pr_merged")
    ev = (ev.withColumn("is_bot", F.col("actor_login").rlike(BOT_RE))
            .withColumn("is_control", F.coalesce(is_control, F.lit(False)))
            # who exercised control: the merger for merged PRs, otherwise the actor
            .withColumn("control_actor_id", F.when(F.col("is_control"),
                        F.when(merged_pr, F.coalesce("pr_merged_by_id", "actor_id")).otherwise(F.col("actor_id"))))
            .withColumn("control_actor_login", F.when(F.col("is_control"),
                        F.when(merged_pr, F.coalesce("pr_merged_by_login", "actor_login")).otherwise(F.col("actor_login"))))
            .withColumn("month", F.date_format("created_at", "yyyy-MM"))
            .withColumn("_ingested_at", F.current_timestamp())
            .drop("rx_id"))

    # dedupe on event id (overlapping captures can repeat an event)
    ev = ev.dropDuplicates(["event_id"]).persist()

    # ---- write Silver. Dynamic partition overwrite replaces only the months written,
    # so only this run's own months go to events/; the rest goes to events_spill/run=<id>.
    in_win = F.col("month").isin(months_in)
    n_spill = ev.filter(~in_win).count()
    events_cols = [c for c in ev.columns if c not in ("_title", "_body")]
    ev.filter(in_win).select(*events_cols).write.mode("overwrite").partitionBy("month").parquet(f"{args.out}/events")
    write_or_clear(spark, ev.filter(~in_win).select(*events_cols), n_spill,
                   f"{args.out}/events_spill/run={args.run_id}")
    t_written = time.time()

    text = (ev.filter(((F.col("type") == "IssuesEvent") | (F.col("type") == "PullRequestEvent"))
                      & (F.col("action") == "opened"))
              .select("event_id", "repo_id", "repo_name", "created_at", "month",
                      F.when(F.col("type") == "PullRequestEvent", "pr").otherwise("issue").alias("kind"),
                      "number", "author_login", "is_bot",
                      F.col("_title").alias("title"),
                      F.substring(F.coalesce("_body", F.lit("")), 1, TEXT_MAX).alias("body")))
    text.filter(in_win).write.mode("overwrite").partitionBy("month").parquet(f"{args.out}/issue_text")
    write_or_clear(spark, text.filter(~in_win), text.filter(~in_win).count(),
                   f"{args.out}/issue_text_spill/run={args.run_id}")

    # ---- checks
    agg = ev.agg(F.count(F.lit(1)).alias("events"),
                 F.countDistinct("event_id").alias("distinct_ids"),
                 F.countDistinct("repo_id").alias("repos"),
                 F.avg(F.col("is_bot").cast("double")).alias("bot_share"),
                 F.sum(F.col("is_control").cast("int")).alias("control_events"),
                 F.date_format(F.min("created_at"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("first_event"),
                 F.date_format(F.max("created_at"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("last_event")).first()
    by_name = (ev.filter(~F.col("repo_id").isin(ids))
                 .groupBy("repo_id").agg(F.max("repo_name").alias("repo_name"),
                                         F.count(F.lit(1)).alias("events")))
    by_name.coalesce(1).write.mode("overwrite").option("header", True).csv(
        f"{args.out}/_checks/{args.run_id}_ids_from_names")
    n_by_name = by_name.count()
    types = {r["type"]: r["count"] for r in ev.groupBy("type").count().collect()}

    b, pr, pa = obs_raw.get, obs_pre.get, obs_parse.get
    report = {
        "run_id": args.run_id,
        "prefilter": not args.no_prefilter,
        "input_files": len(files),
        "hours": [hours_read[0], hours_read[-1]] if hours_read else None,
        "months_written": [months_in[0], months_in[-1]] if months_in else None,
        "spill_events": n_spill,
        "targets": {"ids": len(ids), "names": len(names)},
        "bronze_lines_read": b["lines_read"],
        "prefilter_lines_kept": pr["lines_kept"],
        "prefilter_keep_share": round(pr["lines_kept"] / max(b["lines_read"], 1), 5),
        "regex_no_match": pr["regex_no_match"],
        "rows_parsed_after_filter": pa["rows_parsed"],
        "parse_failures": pa["parse_failures"],
        "prefilter_id_mismatch": pa["prefilter_id_mismatch"],
        "silver_events": agg["events"],
        "duplicates_removed": pa["rows_parsed"] - pa["parse_failures"] - agg["events"],
        "silver_distinct_repos": agg["repos"],
        "repos_matched_by_name_only": n_by_name,
        "bot_share": round(agg["bot_share"] or 0, 4),
        "control_events": agg["control_events"],
        "event_types": dict(sorted(types.items(), key=lambda kv: -kv[1])),
        "first_event": agg["first_event"], "last_event": agg["last_event"],
        "seconds_total": round(time.time() - t0, 1),
        "seconds_to_silver_written": round(t_written - t0, 1),
    }

    failures = []
    if report["prefilter_id_mismatch"]:
        failures.append("prefilter id != parsed repo.id")
    if agg["events"] != agg["distinct_ids"]:
        failures.append("event_id not unique after dedupe")
    if args.manifest:
        m = (spark.read.option("header", True).csv(f"{args.manifest}/*.csv")
             .filter(F.col("http_status") == "200")
             .dropDuplicates(["hour"]))
        m_in = m.filter(F.col("hour").isin(hours_read))
        expected = m_in.agg(F.sum(F.col("n_lines").cast("long"))).first()[0] or 0
        report["manifest_lines_expected"] = expected
        report["manifest_hours_in_input"] = m_in.count()
        if expected != b["lines_read"]:
            failures.append(f"bronze lines read {b['lines_read']} != manifest {expected}")
        if report["manifest_hours_in_input"] != len(hours_read):
            failures.append("input files and manifest hours differ")
    report["checks_failed"] = failures

    out = json.dumps(report, indent=2, default=str)
    print(out)
    write_text(spark, out, f"{args.out}/_checks/{args.run_id}")
    spark.stop()
    if failures:
        raise SystemExit("CHECKS FAILED: " + "; ".join(failures))


if __name__ == "__main__":
    main()
