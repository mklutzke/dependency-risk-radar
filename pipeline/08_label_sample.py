"""
Pipeline 08 - Draw the issue/PR text samples for the AI step (skills/issue-labeling).

Reads Silver issue_text (opened issues and PRs on target repos, title + body),
drops bots, and writes two deterministic samples:

  data/labels/sample.csv   HAND sample (default 200 rows) with an empty `label`
                           column for Morgan. Rows are interleaved so any prefix
                           (e.g. the first 100) keeps the same mix.
  data/labels/claude.csv   CLAUDE set (default 2,000 rows) = the hand sample +
                           more rows drawn the same way. pipeline/09 labels it;
                           agreement is measured on the overlap.

Two pools, recorded per row so results can be reported honestly:
  random   uniform over all non-bot issues/PRs                    (60%)
  keyword  title/body matches handoff/maintenance/security words  (40%),
           because maintainer_change threads are rare (< 1% at random)

Run in Cloud Shell after copying a spread of Silver months (2 per year):
  mkdir -p data/silver_text && for M in 2015-03 2015-09 2016-03 2016-09 2017-03 2017-09 2018-03 2018-09 2019-03 2019-09; do
    gcloud storage cp -r "gs://$BUCKET/silver/issue_text/month=$M" data/silver_text/; done
  python3 pipeline/08_label_sample.py
"""
import argparse
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[1]
KEYWORDS = (r"(?i)\b(maintain(ed|er|ers|ing)?|abandon(ed)?|dead|alive|unmaintained|transfer(red)?|ownership|"
            r"take over|publish (access|rights)|collaborator|deprecat(ed|e)|fork|new release|"
            r"secur(e|ity)|vulnerab(le|ility)|cve-|exploit|malicious|xss|injection|prototype pollution|redos)\b")
EXCERPT = 1500


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--text", default=str(ROOT / "data/silver_text"), help="local copy of Silver issue_text months")
    ap.add_argument("--out", default=str(ROOT / "data/labels"))
    ap.add_argument("--hand", type=int, default=200)
    ap.add_argument("--claude", type=int, default=2000)
    ap.add_argument("--seed", type=int, default=20261211)
    args = ap.parse_args()

    spark = (SparkSession.builder.master("local[2]").appName("drr-08-sample")
             .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    t = (spark.read.parquet(args.text)
              .where(~F.col("is_bot") & F.col("title").isNotNull())
              .withColumn("text", F.concat_ws("\n", "title", "body"))
              .withColumn("is_kw", F.col("text").rlike(KEYWORDS))
              .withColumn("h", F.xxhash64("event_id", F.lit(args.seed))))
    total, kw = t.count(), t.where("is_kw").count()
    print(f"{total:,} non-bot issues/PRs in the copied months, {kw:,} ({kw / max(total, 1):.1%}) match keywords")

    n_kw = int(round(args.claude * 0.4))
    rnd = t.orderBy("h").limit(args.claude - n_kw).withColumn("pool", F.lit("random"))
    kwd = (t.where("is_kw").join(rnd.select("event_id"), "event_id", "left_anti")
             .orderBy("h").limit(n_kw).withColumn("pool", F.lit("keyword")))
    s = rnd.unionByName(kwd)
    # interleave pools so every prefix keeps ~60/40: rank within pool, scaled to its share
    w = Window.partitionBy("pool").orderBy("h")
    s = (s.withColumn("r", F.row_number().over(w))
          .withColumn("pos", F.when(F.col("pool") == "random", F.col("r") / F.lit(0.6))
                      .otherwise(F.col("r") / F.lit(0.4)))
          .orderBy("pos", "pool"))
    rows = s.select("event_id", "repo_name", "kind", "number", "created_at", "pool", "title",
                    F.substring(F.coalesce("body", F.lit("")), 1, EXCERPT).alias("body_excerpt")).collect()
    spark.stop()

    import csv
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    cols = ["sample_id", "event_id", "pool", "repo_name", "kind", "created_at", "url", "title", "body_excerpt"]
    def rec(i, r):
        path = "pull" if r["kind"] == "pr" else "issues"
        return {"sample_id": i + 1, "event_id": r["event_id"], "pool": r["pool"], "repo_name": r["repo_name"],
                "kind": r["kind"], "created_at": str(r["created_at"])[:10],
                "url": f"https://github.com/{r['repo_name']}/{path}/{r['number']}",
                "title": r["title"], "body_excerpt": r["body_excerpt"].replace("\r", "")}
    with open(out / "claude.csv", "w", newline="", encoding="utf-8") as fh:
        wr = csv.DictWriter(fh, fieldnames=cols)
        wr.writeheader()
        for i, r in enumerate(rows):
            wr.writerow(rec(i, r))
    with open(out / "sample.csv", "w", newline="", encoding="utf-8-sig") as fh:   # -sig: Excel reads UTF-8
        wr = csv.DictWriter(fh, fieldnames=cols[:4] + ["url", "title", "body_excerpt", "label", "notes"],
                            extrasaction="ignore")
        wr.writeheader()
        for i, r in enumerate(rows[:args.hand]):
            wr.writerow({**rec(i, r), "label": "", "notes": ""})
    pools = {p: sum(r["pool"] == p for r in rows[:args.hand]) for p in ("random", "keyword")}
    print(f"wrote {out / 'sample.csv'} ({args.hand} rows to hand-label: {pools}) and "
          f"{out / 'claude.csv'} ({len(rows)} rows for Claude)")
    print("labels: security_report | maintenance_concern | maintainer_change | other  (skills/issue-labeling)")


if __name__ == "__main__":
    main()
