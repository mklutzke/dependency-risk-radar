"""
Pipeline 10 - Serve: load Platinum into MongoDB Atlas, then ask it twice.

Collections in database `drr` (full reload each run, so it's safe to rerun):
  repos               one doc per repo (_id = GitHub repo_id): name, packages,
                      download rank, latest score + evidence (Dec 2019), peak
                      score, handoff episodes (score >= 8), advisories, label counts.
                      What Claude reads over the MongoDB MCP server.
  repo_month_signals  the monthly signals that fired (sparse), for ask-it-twice
  text_labels         Claude's issue/PR labels (pipeline/09), if present
  live_alerts, live_batches   written by the stream (pipeline/07); not touched here

Ask it twice: runs sql/mongodb/01_score_from_signals.json in Atlas, which
recomputes every repo-month score from repo_month_signals alone, and compares
each (repo, month) with DuckDB's data/platinum/repo_risk.parquet.
-> data/platinum/ask_it_twice.json (+ printed)

Run on the laptop from the repo root (needs duckdb + pymongo; MONGODB_URI in .env,
never printed):
  python pipeline/10_load_atlas.py              # load + ask it twice
  python pipeline/10_load_atlas.py --dry-run    # build the documents into data/atlas_dryrun/ only
"""
import argparse
import csv
import json
import os
from datetime import date, datetime
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
WINDOW_END = "2019-12"


def env_uri():
    if os.environ.get("MONGODB_URI"):
        return os.environ["MONGODB_URI"]
    env = ROOT / ".env"
    if env.exists():
        for line in env.read_text(encoding="utf-8").splitlines():
            if line.strip().startswith("MONGODB_URI="):
                return line.split("=", 1)[1].strip().strip('"').strip("'")
    raise SystemExit("MONGODB_URI not found in the environment or .env")


def idx(month):
    return int(month[:4]) * 12 + int(month[5:7]) - 1


def clean(v):
    if isinstance(v, (datetime, date)):
        return v.isoformat()
    if isinstance(v, dict):
        return {k: clean(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [clean(x) for x in v]
    return v


def rows(c, sql):
    r = c.sql(sql)
    cols = r.columns
    return [dict(zip(cols, t)) for t in r.fetchall()]


def build(data):
    c = duckdb.connect()
    c.sql(f"CREATE TABLE rr AS SELECT * FROM read_parquet('{data}/platinum/repo_risk.parquet')")
    c.sql(f"CREATE TABLE sig AS SELECT * FROM read_parquet('{data}/platinum/repo_month_signals.parquet')")
    c.sql(f"CREATE TABLE pkg AS SELECT * FROM read_parquet('{data}/gold/dim_package/*.parquet')")
    adv_path, lab_path = Path(data) / "advisories.csv", Path(data) / "labels/fact_text_label.csv"
    if adv_path.exists():
        c.sql(f"""CREATE TABLE adv AS SELECT package, source_id, kind, title, severity,
                  substr(disclosed, 1, 10) AS disclosed FROM read_csv_auto('{adv_path}', all_varchar = true)""")
    else:
        c.sql("CREATE TABLE adv (package VARCHAR, source_id VARCHAR, kind VARCHAR, title VARCHAR, "
              "severity VARCHAR, disclosed VARCHAR)")
    has_labels = lab_path.exists()
    if has_labels:
        c.sql(f"CREATE TABLE lab AS SELECT * FROM read_csv_auto('{lab_path}', all_varchar = true)")

    repos = rows(c, f"""
      WITH latest AS (
        SELECT repo_id, arg_max({{'as_of_month': as_of_month, 'risk_score': risk_score, 'signals': signals,
                                  'evidence': evidence, 'abandoned': abandoned,
                                  'months_since_last_control': months_since_last_control,
                                  'months_since_last_event': months_since_last_event,
                                  'days_since_release': days_since_release}}, as_of_month_sk) AS latest,
               arg_max(repo_name, as_of_month_sk) AS repo_name, min(as_of_month) AS first_month,
               count(*) AS months
        FROM rr GROUP BY repo_id),
      peak AS (
        SELECT repo_id, arg_max({{'as_of_month': as_of_month, 'risk_score': risk_score, 'signals': signals,
                                  'evidence': evidence}}, risk_score * 1000000 - as_of_month_sk) AS peak
        FROM rr WHERE risk_score > 0 GROUP BY repo_id),
      ep AS (   -- first month of each stretch at score >= 8
        SELECT repo_id, list({{'as_of_month': as_of_month, 'risk_score': risk_score, 'signals': signals,
                               'evidence': evidence}} ORDER BY as_of_month) AS episodes
        FROM (SELECT *, lag(risk_score, 1, 0) OVER (PARTITION BY repo_id ORDER BY as_of_month_sk) AS prev FROM rr)
        WHERE risk_score >= 8 AND prev < 8 GROUP BY repo_id),
      pk AS (
        SELECT repo_id, list(package ORDER BY download_rank NULLS LAST) AS packages, count(*) AS n_packages,
               min(download_rank) AS best_download_rank
        FROM pkg WHERE repo_id IS NOT NULL GROUP BY repo_id),
      av AS (
        SELECT p.repo_id, list(DISTINCT {{'source_id': a.source_id, 'kind': a.kind, 'disclosed': a.disclosed,
                                          'package': a.package, 'title': a.title}}) AS advisories
        FROM adv a JOIN pkg p USING (package) WHERE p.repo_id IS NOT NULL GROUP BY p.repo_id)
      {", lb AS (SELECT r.repo_id, map_from_entries(list(struct_pack(k := label, v := n))) AS label_counts FROM "
       "(SELECT l.label, d.repo_id, count(*) AS n FROM lab l JOIN (SELECT DISTINCT repo_id, repo_name FROM rr) d "
       "ON lower(d.repo_name) = lower(l.repo_name) GROUP BY ALL) r GROUP BY r.repo_id)" if has_labels else ""}
      SELECT l.repo_id AS _id, l.repo_name, 'https://github.com/' || l.repo_name AS url,
             coalesce(pk.packages[1:10], []) AS packages, coalesce(pk.n_packages, 0) AS n_packages,
             pk.best_download_rank, l.first_month AS history_from, '{WINDOW_END}' AS history_to,
             l.months AS history_months, l.latest, p.peak, coalesce(ep.episodes, []) AS handoff_episodes,
             coalesce(list_sort(av.advisories, 'ASC'), []) AS advisories
             {", lb.label_counts" if has_labels else ""}
      FROM latest l LEFT JOIN peak p USING (repo_id) LEFT JOIN ep USING (repo_id)
      LEFT JOIN pk USING (repo_id) LEFT JOIN av USING (repo_id)
      {"LEFT JOIN lb USING (repo_id)" if has_labels else ""}
      ORDER BY l.repo_id""")
    for r in repos:
        r["advisories"] = sorted(r["advisories"], key=lambda a: a["disclosed"] or "")
        if r.get("label_counts") is not None:
            r["label_counts"] = dict(r["label_counts"])

    signals = rows(c, "SELECT repo_id || ':' || month_sk AS _id, * FROM sig")
    labels = []
    if has_labels:
        labels = rows(c, "SELECT event_id AS _id, * EXCLUDE (event_id) FROM lab")
        cl = Path(data) / "labels/claude.csv"
        if cl.exists():
            titles = {r["event_id"]: r["title"] for r in csv.DictReader(open(cl, encoding="utf-8"))}
            for l in labels:
                l["title"] = titles.get(l["_id"])
    duck = {(r["repo_id"], idx(r["as_of_month"])): r["risk_score"]
            for r in rows(c, f"SELECT repo_id, as_of_month, risk_score FROM rr "
                             f"WHERE risk_score > 0 AND as_of_month <= '{WINDOW_END}'")}
    return clean(repos), clean(signals), clean(labels), duck


def compare(duck, mql_rows):
    mql = {(r["repo_id"], r["as_of_idx"]): r["risk_score"] for r in mql_rows if r["risk_score"] > 0}
    keys = set(duck) | set(mql)
    diff = sorted(k for k in keys if duck.get(k) != mql.get(k))
    dist = lambda d: {s: sum(1 for v in d.values() if v == s) for s in sorted(set(d.values()))}  # noqa: E731
    es = 2242185
    return {
        "rows_duckdb": len(duck), "rows_mql": len(mql), "mismatches": len(diff),
        "mismatch_examples": [{"repo_id": k[0], "month_idx": k[1], "duckdb": duck.get(k), "mql": mql.get(k)}
                              for k in diff[:10]],
        "score_distribution_duckdb": dist(duck), "score_distribution_mql": dist(mql),
        "event_stream_2018": {f"2018-{m:02d}": [duck.get((es, 2018 * 12 + m - 1), 0), mql.get((es, 2018 * 12 + m - 1), 0)]
                              for m in range(7, 13)},
        "agree": not diff,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default=str(ROOT / "data"))
    ap.add_argument("--db", default="drr")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    repos, signals, labels, duck = build(args.data)
    print(f"built {len(repos):,} repo docs, {len(signals):,} signal docs, {len(labels):,} label docs")
    spec = json.loads((ROOT / "sql/mongodb/01_score_from_signals.json").read_text())
    pipeline = json.loads(json.dumps(spec["pipeline"]).replace('"__MAX_MONTH_IDX__"', str(idx(WINDOW_END))))

    if args.dry_run:
        out = Path(args.data) / "atlas_dryrun"
        out.mkdir(exist_ok=True)
        for name, docs in (("repos", repos), ("repo_month_signals", signals), ("text_labels", labels)):
            with open(out / f"{name}.jsonl", "w", encoding="utf-8") as fh:
                for d in docs:
                    fh.write(json.dumps(d) + "\n")
        (out / "pipeline.json").write_text(json.dumps(pipeline, indent=1))
        print(f"dry run: wrote {out}")
        return

    import pymongo
    client = pymongo.MongoClient(env_uri(), serverSelectionTimeoutMS=15000)
    client.admin.command("ping")
    db = client[args.db]
    print(f"connected to Atlas, database {args.db!r}")
    for name, docs in (("repos", repos), ("repo_month_signals", signals), ("text_labels", labels)):
        if not docs:
            continue
        db[name].drop()
        for i in range(0, len(docs), 1000):
            db[name].insert_many(docs[i:i + 1000], ordered=False)
        print(f"  {name}: {db[name].count_documents({}):,} docs")
    db.repos.create_index("repo_name")
    db.repos.create_index("packages")
    db.repos.create_index([("latest.risk_score", -1)])
    db.repos.create_index([("peak.risk_score", -1)])
    db.repo_month_signals.create_index([("repo_id", 1), ("month_idx", 1)])
    if labels:
        db.text_labels.create_index("label")
        db.text_labels.create_index("repo_name")
    db.live_alerts.create_index([("severity", 1), ("event_time", -1)])
    db.live_alerts.create_index("repo_id")

    mql_rows = list(db[spec["collection"]].aggregate(pipeline))
    rep = compare(duck, mql_rows)
    (Path(args.data) / "platinum").mkdir(exist_ok=True)
    (Path(args.data) / "platinum/ask_it_twice.json").write_text(json.dumps(rep, indent=2))
    print(f"\nASK IT TWICE: DuckDB {rep['rows_duckdb']:,} scored repo-months, MQL {rep['rows_mql']:,}, "
          f"mismatches {rep['mismatches']}  -> {'AGREE' if rep['agree'] else 'DISAGREE'}")
    print("event-stream 2018 [DuckDB, MQL]:", rep["event_stream_2018"])
    print("score distribution DuckDB:", rep["score_distribution_duckdb"])
    print("score distribution MQL:   ", rep["score_distribution_mql"])


if __name__ == "__main__":
    main()
