"""
Pipeline 03 - Spark: Silver -> Gold star schema (slides 6-8).

Reads every Silver month (events/ + events_spill/, deduped on event_id) plus the
landing manifest and the npm reference files, and writes:

  <out>/dim_month             one row per calendar month in the landed window.
                              Coverage comes from the landing MANIFEST (hours landed
                              / hours in month), not the BigQuery day flags, which
                              miss single-hour gaps and flag days the raw files have.
  <out>/dim_repo              SCD2: one row per name version of a repo_id, from the
                              monthly dominant name in GH Archive. Renames become
                              new versions; repo_id stays the natural key.
  <out>/dim_actor             one row per GitHub account seen (latest login, is_bot)
  <out>/dim_package           one row per npm package, linked to repo_id / repo_sk
  <out>/fact_repo_month       grain repo x month, DENSE: every month from the repo's
                              first event in the window to the window end, so silent
                              months exist as rows (zeros) for dormancy.
  <out>/fact_package_release  one row per npm version: publisher, publisher_changed
  <out>/_checks/<run>         layer checks + case study + spot-check list (also printed)

Actor-based metrics exclude bots (Silver's is_bot, and the bot regex applied to the
control actor). "new controller" = an account's first control event on the repo
WITHIN THE LOADED HISTORY; months_in_window lets Platinum require >= 12 months of
history before scoring. Not here yet: maintenance_threads (Claude labels, later).

Checks (fail loudly):
  gold   fact events per month == Silver events per month (in scope)
  gold   one row per (repo_id, month_sk); every fact row has a repo_sk
  gold   one current version per repo in dim_repo
  silver every landed hour shows up in its month's Silver partition (catches a month
         overwritten by a later run, or a missing Silver run)

Usage (local):
  spark-submit pipeline/03_gold.py --silver data/silver \
      --manifest data/bronze/gharchive/_manifest --targets data/target_repos.csv \
      --packages data/npm_packages.csv --releases data/npm_releases.csv --out data/gold
Usage (GKE): SPARK_SCRIPT=03_gold.py bash infra/05_spark_job.sh gold -- <same flags, gs://>
"""
import argparse
import calendar
import importlib.util
import json
import math
import time
from datetime import date, datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

# Same bot rule as Silver (pipeline/02); loaded from there so the two never drift.
_spec = importlib.util.spec_from_file_location("silver02", Path(__file__).with_name("02_silver_events.py"))
_silver = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_silver)
BOT_RE = _silver.BOT_RE

CASE_REPO = "dominictarr/event-stream"
CASE_MONTHS = ("2018-06", "2018-12")
HOUR_GAP_TOLERANCE = 0.01   # share of landed hours allowed to have no target events


def month_idx(col):
    return F.substring(col, 1, 4).cast("int") * 12 + F.substring(col, 6, 2).cast("int") - 1


def idx_to_month(i):
    return f"{i // 12:04d}-{i % 12 + 1:02d}"


def path_exists(spark, path):
    jp = spark._jvm.org.apache.hadoop.fs.Path(path)
    return jp.getFileSystem(spark._jsc.hadoopConfiguration()).exists(jp)


def rows(df, n=None):
    out = [r.asDict(recursive=True) for r in (df.limit(n) if n else df).collect()]
    return json.loads(json.dumps(out, default=str))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--silver", required=True, help="Silver root (has events/, maybe events_spill/)")
    ap.add_argument("--manifest", required=True, help="landing manifest folder")
    ap.add_argument("--targets", required=True, help="target_repos.csv (after 00b)")
    ap.add_argument("--packages", required=True, help="npm_packages.csv")
    ap.add_argument("--releases", required=True, help="npm_releases.csv")
    ap.add_argument("--out", required=True, help="Gold root (local or gs://)")
    ap.add_argument("--coverage-min", type=float, default=0.95,
                    help="share of a month's hours that must be landed for gha_coverage_ok")
    ap.add_argument("--run-id", default=datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("drr-03-gold")
             .config("spark.sql.session.timeZone", "UTC")
             # keep month=YYYY-MM a string
             .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
             .getOrCreate())
    t0 = time.time()
    failures, report = [], {"run_id": args.run_id}

    # ------------------------------------------------------------------ Silver
    ev = spark.read.parquet(f"{args.silver}/events")
    n_main = ev.count()
    n_spill = 0
    if path_exists(spark, f"{args.silver}/events_spill"):
        sp = spark.read.parquet(f"{args.silver}/events_spill").drop("run")
        n_spill = sp.count()
        ev = ev.unionByName(sp, allowMissingColumns=True)
    ev = ev.dropDuplicates(["event_id"]).persist()

    # ------------------------------------------------------------------ targets / scope
    t = spark.read.option("header", True).csv(args.targets)
    trows = t.collect()
    ids = sorted({int(r.repo_id) for r in trows if r.repo_id})
    unresolved = sorted({r.repo_name.lower() for r in trows if not r.repo_id})
    # Keep target ids, plus repos found by name whose id 00b could not resolve. A name
    # match on some OTHER id means a different repo once held that name: drop it.
    in_scope = F.col("repo_id").isin(ids) | F.lower("repo_name").isin(unresolved)

    # ------------------------------------------------------------------ dim_month (manifest)
    man = spark.read.option("header", True).csv(f"{args.manifest}/*.csv").select("hour", "http_status")
    best = man.groupBy("hour").agg(F.max(F.when(F.col("http_status") == "200", 2)
                                          .when(F.col("http_status") == "404", 1).otherwise(0)).alias("s"))
    per_month = {r["month"]: r for r in best.groupBy(F.substring("hour", 1, 7).alias("month")).agg(
        F.sum((F.col("s") == 2).cast("int")).alias("landed"),
        F.sum((F.col("s") == 1).cast("int")).alias("h404")).collect()}
    if not per_month:
        raise SystemExit("manifest is empty")
    lo, hi = min(map(month_idx_py, per_month)), max(map(month_idx_py, per_month))
    window = [idx_to_month(i) for i in range(lo, hi + 1)]

    # Silver hours per month: every landed hour should contribute target events
    hours_present = {r["month"]: r["n"] for r in ev.filter(F.substring("hour", 1, 7) == F.col("month"))
                     .groupBy("month").agg(F.countDistinct("hour").alias("n")).collect()}

    dm = []
    for m in window:
        y, mo = int(m[:4]), int(m[5:])
        expected = calendar.monthrange(y, mo)[1] * 24
        landed = per_month[m]["landed"] if m in per_month else 0
        h404 = per_month[m]["h404"] if m in per_month else 0
        cov = landed / expected
        dm.append((y * 100 + mo, m, date(y, mo, 1), y, (mo - 1) // 3 + 1, expected, landed, h404,
                   expected - landed - h404, round(cov, 5), cov >= args.coverage_min,
                   hours_present.get(m, 0), month_idx_py(m)))
    dim_month = spark.createDataFrame(dm, "month_sk int, month string, month_start date, year int, "
                                          "quarter int, hours_expected int, hours_landed int, hours_404 int, "
                                          "hours_not_landed int, coverage double, gha_coverage_ok boolean, "
                                          "silver_hours_present int, month_idx int")
    gaps = [{"month": r[1], "hours_landed": r[6], "silver_hours_present": r[11]} for r in dm
            if r[6] and r[11] < r[6] - max(2, math.ceil(HOUR_GAP_TOLERANCE * r[6]))]
    if gaps:
        failures.append(f"{len(gaps)} month(s) have landed hours missing from Silver "
                        "(month overwritten by a later run, or Silver not run): see silver_hour_gaps")

    # ------------------------------------------------------------------ events in scope and window
    evs = ev.filter(in_scope)
    n_scope = evs.count()
    evs = evs.filter(F.col("month").isin(window)).withColumn("month_idx", month_idx(F.col("month"))).persist()
    n_gold = evs.count()

    # ------------------------------------------------------------------ dim_repo (SCD2)
    named = (evs.groupBy("repo_id", "month_idx", F.lower("repo_name").alias("name_key"))
                .agg(F.count(F.lit(1)).alias("n"), F.min("created_at").alias("first_at"),
                     F.max("repo_name").alias("repo_name")))
    w = Window.partitionBy("repo_id", "month_idx").orderBy(F.desc("n"), F.desc("name_key"))
    monthly = named.withColumn("r", F.row_number().over(w)).filter("r = 1").drop("r", "n")
    wm = Window.partitionBy("repo_id").orderBy("month_idx")
    monthly = (monthly.withColumn("prev", F.lag("name_key").over(wm))
                      .withColumn("chg", (F.col("prev").isNull() | (F.col("prev") != F.col("name_key"))).cast("int"))
                      .withColumn("ver", F.sum("chg").over(wm.rowsBetween(Window.unboundedPreceding, 0))))
    versions = (monthly.groupBy("repo_id", "ver")
                       .agg(F.min_by("repo_name", "month_idx").alias("repo_name"),
                            F.min("month_idx").alias("first_idx"),
                            F.min("first_at").alias("valid_from")))
    wv = Window.partitionBy("repo_id").orderBy("ver")
    tid = (t.filter(F.col("repo_id").isNotNull() & (F.col("repo_id") != ""))
            .groupBy(F.col("repo_id").cast("long").alias("repo_id"))
            .agg(F.min("repo_name").alias("npm_repo_name"),
                 *[F.first(c, ignorenulls=True).alias(a) for c, a in
                   (("current_name", "github_current_name"), ("status", "github_status"), ("archived", "archived"))
                   if c in t.columns]))
    dim_repo = (versions
                .withColumn("valid_to", F.lead("valid_from").over(wv))
                .withColumn("is_current", F.col("valid_to").isNull())
                .withColumn("version", F.col("ver"))
                .withColumn("owner", F.split("repo_name", "/").getItem(0))
                .join(tid, "repo_id", "left")
                .withColumn("matched_by", F.when(F.col("npm_repo_name").isNull(), "name").otherwise("repo_id"))
                .withColumn("repo_sk", F.row_number().over(Window.orderBy("repo_id", "ver")))
                .drop("ver")
                .persist())
    n_cur = dim_repo.groupBy("repo_id").agg(F.sum(F.col("is_current").cast("int")).alias("c")).filter("c != 1").count()
    if n_cur:
        failures.append(f"{n_cur} repos without exactly one current dim_repo version")

    # ------------------------------------------------------------------ dim_actor
    dim_actor = (evs.filter(F.col("actor_id").isNotNull())
                    .groupBy("actor_id")
                    .agg(F.max_by("actor_login", "created_at").alias("login"),
                         F.countDistinct("actor_login").alias("n_logins"),
                         F.max(F.col("is_bot").cast("int")).cast("boolean").alias("is_bot"),
                         F.min("created_at").alias("first_seen"), F.max("created_at").alias("last_seen"),
                         F.count(F.lit(1)).alias("events"))
                    .withColumn("actor_sk", F.row_number().over(Window.orderBy("actor_id"))))

    # ------------------------------------------------------------------ fact_repo_month
    hum = ~F.col("is_bot")
    is_type = lambda ty: F.col("type") == ty  # noqa: E731
    ctrl_h = F.col("is_control") & ~F.coalesce(F.col("control_actor_login"), F.lit("")).rlike(BOT_RE)
    member_added = is_type("MemberEvent") & (F.col("action") == "added")
    rel_tag = (F.when(is_type("ReleaseEvent") & (F.col("action") == "published"), F.col("release_tag"))
                .when(is_type("CreateEvent") & (F.col("ref_type") == "tag"), F.col("ref")))
    opened = F.col("action") == "opened"

    agg = evs.groupBy("repo_id", "month_idx").agg(
        F.count(F.lit(1)).alias("events"),
        F.sum(F.col("is_bot").cast("int")).alias("bot_events"),
        F.countDistinct(F.when(hum, F.col("actor_id"))).alias("active_actors"),
        F.sum((hum & is_type("PushEvent")).cast("int")).alias("pushes"),
        F.countDistinct(F.when(hum & is_type("PushEvent"), F.col("actor_id"))).alias("distinct_pushers"),
        F.sum(ctrl_h.cast("int")).alias("control_events"),
        F.countDistinct(F.when(ctrl_h, F.col("control_actor_id"))).alias("distinct_controllers"),
        F.max(F.when(ctrl_h, F.col("created_at"))).alias("_last_control_at"),
        F.sum(member_added.cast("int")).alias("members_added"),
        F.array_sort(F.collect_set(F.when(member_added, F.col("member_login")))).alias("members_added_logins"),
        F.countDistinct(rel_tag).alias("releases"),
        F.max(F.when(rel_tag.isNotNull(), F.col("created_at"))).alias("_last_release_at"),
        F.sum((is_type("IssuesEvent") & opened).cast("int")).alias("issues_opened"),
        F.sum((is_type("PullRequestEvent") & opened).cast("int")).alias("prs_opened"),
        F.sum((is_type("PullRequestEvent") & (F.col("action") == "closed")
               & F.coalesce(F.col("pr_merged"), F.lit(False))).cast("int")).alias("prs_merged"),
        F.sum(is_type("WatchEvent").cast("int")).alias("stars"),
        F.sum(is_type("ForkEvent").cast("int")).alias("forks"),
    )

    # top pusher (non-bot), by push events
    pp = (evs.filter(hum & is_type("PushEvent"))
             .groupBy("repo_id", "month_idx", "actor_id")
             .agg(F.count(F.lit(1)).alias("n"), F.max("actor_login").alias("login")))
    wt = Window.partitionBy("repo_id", "month_idx").orderBy(F.desc("n"), "actor_id")
    top = (pp.withColumn("r", F.row_number().over(wt)).filter("r = 1")
             .select("repo_id", "month_idx", F.col("n").alias("top_pusher_pushes"),
                     F.col("login").alias("top_pusher_login")))

    # new controllers: first control event per (repo, account) within the loaded history
    ctl = evs.filter(ctrl_h).select("repo_id", "month_idx", "control_actor_id", "control_actor_login", "created_at")
    first = (ctl.groupBy("repo_id", "control_actor_id")
                .agg(F.min("month_idx").alias("first_idx"),
                     F.min_by("control_actor_login", "created_at").alias("login")))
    newc = (first.groupBy("repo_id", F.col("first_idx").alias("month_idx"))
                 .agg(F.count(F.lit(1)).alias("new_controllers"),
                      F.slice(F.array_sort(F.collect_list("login")), 1, 10).alias("new_controller_logins")))
    newc_ev = (ctl.join(first, ["repo_id", "control_actor_id"])
                  .filter(F.col("month_idx") == F.col("first_idx"))
                  .groupBy("repo_id", "month_idx").agg(F.count(F.lit(1)).alias("_new_ctrl_events")))

    # first response to issues/PRs opened this month: first non-bot comment by someone else
    op = (evs.filter(hum & opened & (is_type("IssuesEvent") | is_type("PullRequestEvent")))
             .groupBy("repo_id", "number")
             .agg(F.min("created_at").alias("opened_at"), F.min_by("actor_login", "created_at").alias("author"),
                  F.min_by("month_idx", "created_at").alias("month_idx")))
    cm = (evs.filter(hum & (is_type("IssueCommentEvent") | is_type("PullRequestReviewCommentEvent")))
             .select("repo_id", "number", F.col("actor_login").alias("by"), F.col("created_at").alias("at")))
    fr = (op.join(cm, ["repo_id", "number"])
            .filter((F.col("at") > F.col("opened_at")) & (F.lower("by") != F.lower("author")))
            .groupBy("repo_id", "number", "month_idx", "opened_at").agg(F.min("at").alias("first_at"))
            .withColumn("h", (F.unix_timestamp("first_at") - F.unix_timestamp("opened_at")) / 3600.0))
    resp = fr.groupBy("repo_id", "month_idx").agg(
        F.count(F.lit(1)).alias("responses_n"),
        F.round(F.percentile_approx("h", 0.5, 10000), 2).alias("median_first_response_h"))

    # dense grid: every month from the repo's first event to the end of the window
    months_df = F.broadcast(dim_month.select("month_idx", "month_sk", "month", "month_start"))
    starts = evs.groupBy("repo_id").agg(F.min("month_idx").alias("first_idx"))
    grid = starts.crossJoin(months_df).filter(F.col("month_idx") >= F.col("first_idx"))

    counts = ["events", "bot_events", "active_actors", "pushes", "distinct_pushers", "control_events",
              "distinct_controllers", "members_added", "releases", "issues_opened", "prs_opened",
              "prs_merged", "stars", "forks", "new_controllers", "responses_n"]
    empty = F.array().cast("array<string>")
    f = (grid.join(agg, ["repo_id", "month_idx"], "left")
             .join(top, ["repo_id", "month_idx"], "left")
             .join(newc, ["repo_id", "month_idx"], "left")
             .join(newc_ev, ["repo_id", "month_idx"], "left")
             .join(resp, ["repo_id", "month_idx"], "left")
             .fillna(0, subset=counts + ["_new_ctrl_events"])
             .withColumn("members_added_logins", F.coalesce("members_added_logins", empty))
             .withColumn("new_controller_logins", F.coalesce("new_controller_logins", empty)))
    wr = Window.partitionBy("repo_id").orderBy("month_idx").rowsBetween(Window.unboundedPreceding, 0)
    f = (f.withColumn("top_pusher_share", F.round(F.col("top_pusher_pushes") / F.col("pushes"), 4))
          .withColumn("new_controller_control_share",
                      F.round(F.col("_new_ctrl_events") / F.col("control_events"), 4))
          .withColumn("last_release_at", F.last("_last_release_at", ignorenulls=True).over(wr))
          .withColumn("days_since_release",
                      F.datediff(F.last_day("month_start"), F.to_date("last_release_at")))
          .withColumn("months_since_first_event", F.col("month_idx") - F.col("first_idx"))
          .withColumn("months_in_window", F.col("month_idx") - F.lit(lo))
          .withColumn("months_since_last_event", F.col("month_idx") - F.last(
              F.when(F.col("events") > 0, F.col("month_idx")), ignorenulls=True).over(wr))
          .withColumn("months_since_last_control", F.col("month_idx") - F.last(
              F.when(F.col("control_events") > 0, F.col("month_idx")), ignorenulls=True).over(wr)))

    # repo_sk = the dim_repo version in force that month (silent months keep the last one)
    vmap = dim_repo.select("repo_id", F.col("first_idx").alias("v_idx"), "repo_sk")
    wk = Window.partitionBy("repo_id", "month_idx").orderBy(F.desc("v_idx"))
    f = (f.join(vmap, "repo_id").filter(F.col("v_idx") <= F.col("month_idx"))
          .withColumn("r", F.row_number().over(wk)).filter("r = 1"))
    fact = f.select(
        "repo_sk", "repo_id", "month_sk", "month",
        "events", "bot_events", "active_actors",
        "pushes", "distinct_pushers", "top_pusher_pushes", "top_pusher_share", "top_pusher_login",
        "control_events", "distinct_controllers", "new_controllers", "new_controller_logins",
        "new_controller_control_share", "members_added", "members_added_logins",
        "releases", "last_release_at", "days_since_release",
        "issues_opened", "prs_opened", "prs_merged", "responses_n", "median_first_response_h",
        "stars", "forks",
        "months_since_first_event", "months_in_window", "months_since_last_event", "months_since_last_control",
    ).persist()

    # ------------------------------------------------------------------ npm: dim_package, fact_package_release
    pk = spark.read.option("header", True).csv(args.packages)
    by_name = (t.filter(F.col("repo_id").isNotNull() & (F.col("repo_id") != ""))
                .select(F.lower("repo_name").alias("gh"), F.col("repo_id").cast("long").alias("t_id"))
                .dropDuplicates(["gh"]))
    name_ids = (dim_repo.select(F.lower("repo_name").alias("gh"), F.col("repo_id").alias("d_id"))
                        .groupBy("gh").agg(F.min("d_id").alias("d_id")))
    cur = dim_repo.filter("is_current").select(F.col("repo_id").alias("rid"), "repo_sk")
    dim_package = (pk.withColumn("gh", F.lower("github_repo"))
                     .join(F.broadcast(by_name), "gh", "left").join(F.broadcast(name_ids), "gh", "left")
                     .withColumn("repo_id", F.coalesce("t_id", "d_id"))
                     .join(F.broadcast(cur), F.col("repo_id") == F.col("rid"), "left")
                     .withColumn("download_rank", F.col("download_rank").cast("int"))
                     .withColumn("n_maintainers", F.col("n_maintainers").cast("int"))
                     .withColumn("pkgs_in_repo", F.col("pkgs_in_repo").cast("int"))
                     .withColumn("in_monorepo", F.col("pkgs_in_repo") > 1)
                     .withColumn("package_sk", F.row_number().over(Window.orderBy("download_rank", "package")))
                     .select("package_sk", "package", "version", "status", "deprecated", "github_repo",
                             "repo_directory", "repo_id", "repo_sk", "pkgs_in_repo", "in_monorepo",
                             "n_maintainers", "publisher", "download_rank", "high_dependents", "scoped")
                     .persist())

    rl = (spark.read.option("header", True).csv(args.releases)
               .withColumn("published_at", F.to_timestamp("published_at"))
               .withColumn("n_maintainers", F.col("n_maintainers").cast("int"))
               .withColumn("publisher", F.when(F.col("publisher") != "", F.col("publisher"))))
    wp = Window.partitionBy("package").orderBy("published_at", "version")
    wpub = Window.partitionBy("package", "publisher").orderBy("published_at", "version")
    fact_rel = (rl.withColumn("prev_publisher", F.last("publisher", ignorenulls=True)
                              .over(wp.rowsBetween(Window.unboundedPreceding, -1)))
                  .withColumn("publisher_changed", F.col("publisher").isNotNull() & F.col("prev_publisher").isNotNull()
                              & (F.col("publisher") != F.col("prev_publisher")))
                  .withColumn("publisher_is_new", F.col("publisher").isNotNull() & F.col("prev_publisher").isNotNull()
                              & (F.row_number().over(wpub) == 1))
                  .withColumn("month_sk", F.date_format("published_at", "yyyyMM").cast("int"))
                  .join(F.broadcast(dim_package.select("package", "package_sk")), "package", "left")
                  .select("package_sk", "package", "version", "published_at", "month_sk", "publisher",
                          "prev_publisher", "publisher_changed", "publisher_is_new", "n_maintainers")
                  .persist())

    # ------------------------------------------------------------------ write
    dim_month.drop("month_idx").coalesce(1).write.mode("overwrite").parquet(f"{args.out}/dim_month")
    dim_repo.drop("first_idx").coalesce(1).write.mode("overwrite").parquet(f"{args.out}/dim_repo")
    dim_actor.write.mode("overwrite").parquet(f"{args.out}/dim_actor")
    dim_package.coalesce(1).write.mode("overwrite").parquet(f"{args.out}/dim_package")
    fact.repartition(4).write.mode("overwrite").parquet(f"{args.out}/fact_repo_month")
    fact_rel.repartition(4).write.mode("overwrite").parquet(f"{args.out}/fact_package_release")
    t_written = time.time()

    # ------------------------------------------------------------------ checks
    fm = {r["month"]: r["e"] for r in fact.groupBy("month").agg(F.sum("events").alias("e")).collect()}
    sm = {r["month"]: r["c"] for r in evs.groupBy("month").count().withColumnRenamed("count", "c").collect()}
    bad_months = sorted(m for m in set(fm) | set(sm) if fm.get(m, 0) != sm.get(m, 0))
    if bad_months:
        failures.append(f"fact events != Silver events in {len(bad_months)} month(s): {bad_months[:5]}")
    n_fact = fact.count()
    n_keys = fact.select("repo_id", "month_sk").distinct().count()
    if n_keys != n_fact:
        failures.append(f"fact grain not unique: {n_fact} rows, {n_keys} keys")
    n_nosk = fact.filter(F.col("repo_sk").isNull()).count()
    if n_nosk:
        failures.append(f"{n_nosk} fact rows without repo_sk")

    case_id = dim_repo.filter(F.lower("repo_name") == CASE_REPO).select("repo_id").distinct().collect()
    case = []
    if case_id:
        case = rows(fact.filter((F.col("repo_id") == case_id[0][0]) & F.col("month").between(*CASE_MONTHS))
                        .select("month", "events", "pushes", "top_pusher_login", "top_pusher_share",
                                "new_controllers", "new_controller_logins", "members_added_logins",
                                "releases", "control_events")
                        .orderBy("month"))
    # 10 repos to check by hand on GitHub (slide 6): 5 most downloaded, 5 pseudo-random
    yr = window[len(window) // 2][:4]
    yearly = (fact.filter(F.col("month").startswith(yr)).groupBy("repo_id")
                  .agg(F.sum("pushes").alias("pushes"), F.sum("releases").alias("releases"),
                       F.sum("issues_opened").alias("issues_opened"), F.sum("prs_merged").alias("prs_merged"),
                       F.sum("members_added").alias("members_added")))
    named_cur = dim_repo.filter("is_current").select("repo_id", "repo_name")
    pkg_rank = (dim_package.filter(F.col("repo_id").isNotNull())
                           .groupBy("repo_id").agg(F.min("download_rank").alias("best_rank")))
    cand = yearly.join(named_cur, "repo_id").join(pkg_rank, "repo_id", "left")
    spot = (rows(cand.orderBy(F.asc_nulls_last("best_rank")), 5)
            + rows(cand.orderBy(F.xxhash64("repo_id")), 5))
    for s in spot:
        s["url"] = f"https://github.com/{s['repo_name']}"
        s["year"] = yr

    pk_stats = dim_package.agg(F.count(F.lit(1)).alias("n"),
                               F.sum(F.col("repo_id").isNotNull().cast("int")).alias("with_repo"),
                               F.sum(F.col("repo_sk").isNotNull().cast("int")).alias("with_sk")).first()
    rel_stats = fact_rel.agg(F.count(F.lit(1)).alias("n"),
                             F.sum(F.col("publisher_changed").cast("int")).alias("changed"),
                             F.sum(F.col("package_sk").isNull().cast("int")).alias("no_pkg")).first()
    not_ok = [{"month": r[1], "coverage": r[9], "hours_404": r[7], "hours_not_landed": r[8]}
              for r in dm if not r[10]]

    report.update({
        "window": [window[0], window[-1]], "months": len(window),
        "coverage_min": args.coverage_min,
        "months_coverage_not_ok": not_ok,
        "silver_hour_gaps": gaps,
        "silver_rows_read": n_main + n_spill, "silver_spill_rows": n_spill,
        "cross_run_duplicates_removed": n_main + n_spill - ev.count(),
        "events_in_scope": n_scope, "events_outside_window": n_scope - n_gold, "gold_events": n_gold,
        "dim_repo_rows": dim_repo.count(), "repos": dim_repo.select("repo_id").distinct().count(),
        "repos_renamed_in_window": dim_repo.filter("version > 1").select("repo_id").distinct().count(),
        "repos_matched_by_name": dim_repo.filter("matched_by = 'name'").select("repo_id").distinct().count(),
        "dim_actor_rows": dim_actor.count(),
        "fact_repo_month_rows": n_fact,
        "fact_silent_rows": fact.filter("events = 0").count(),
        "fact_rows_with_new_controller": fact.filter("new_controllers > 0").count(),
        "dim_package_rows": pk_stats["n"],
        "package_repo_join_rate": round(pk_stats["with_repo"] / max(pk_stats["n"], 1), 4),
        "package_repo_sk_rate": round(pk_stats["with_sk"] / max(pk_stats["n"], 1), 4),
        "fact_package_release_rows": rel_stats["n"],
        "publisher_changes": rel_stats["changed"],
        "releases_without_package_sk": rel_stats["no_pkg"],
        "case_event_stream": case,
        "spot_check": spot,
        "seconds_total": round(time.time() - t0, 1),
        "seconds_to_gold_written": round(t_written - t0, 1),
        "checks_failed": failures,
    })
    out = json.dumps(report, indent=2, default=str)
    print(out)
    spark.createDataFrame([(out,)], "value string").coalesce(1).write.mode("overwrite").text(
        f"{args.out}/_checks/{args.run_id}")
    spark.stop()
    if failures:
        raise SystemExit("CHECKS FAILED: " + "; ".join(failures))


def month_idx_py(m):
    return int(m[:4]) * 12 + int(m[5:7]) - 1


if __name__ == "__main__":
    main()
