"""
EDA 04 - How much does the risk score depend on its weights and thresholds?

The five signals in sql/duckdb/03 were chosen with event-stream in mind, so
event-stream scoring the maximum is not evidence on its own. This script
re-scores every repo-month under alternative weights, dropped signals and
looser/stricter thresholds, and reports for each variant:

  es_score        event-stream's best score in Sep-Oct 2018 (before disclosure)
  es_max          the highest score possible under that variant
  repos_ge_es     established repos scoring >= event-stream in that month
  pct_ge_es       the same as a share of established repos
  months_ge_es    share of ALL established repo-months (2016-2019) at >= es_score

A robust pattern keeps event-stream in the top fraction of a percent under
most variants. If it only tops the list under the chosen weights, that is
overfitting.

Run from the repo root after Gold is in data/gold/:
  python eda/04_score_sensitivity.py      -> data/score_sensitivity.csv (+ printed table)
"""
import csv
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
CASE = "dominictarr/event-stream"
SIGNALS = ["handoff", "new_ctrl", "top_pusher", "publisher", "member"]
BASE = dict(w=(3, 2, 2, 2, 1), gap=6, share=0.5, min_ctrl=3, tp_share=0.5, tp_min=3, est=12)

VARIANTS = [("chosen (3,2,2,2,1)", {}), ("equal weights", {"w": (1, 1, 1, 1, 1)})]
for i, s in enumerate(SIGNALS):
    w = list(BASE["w"]); w[i] = 0
    VARIANTS.append((f"drop {s}", {"w": tuple(w)}))
VARIANTS += [
    ("GitHub signals only (equal)", {"w": (1, 1, 1, 0, 1)}),
    ("npm publisher only", {"w": (0, 0, 0, 1, 0)}),
    ("handoff gap 3 months", {"gap": 3}), ("handoff gap 12 months", {"gap": 12}),
    ("new-controller share 0.3", {"share": 0.3}), ("new-controller share 0.7", {"share": 0.7}),
    ("top-pusher share 0.3", {"tp_share": 0.3}), ("top-pusher share 0.7", {"tp_share": 0.7}),
    ("established after 6 months", {"est": 6}), ("established after 24 months", {"est": 24}),
]


def main():
    c = duckdb.connect()
    g = ROOT / "data/gold"
    c.sql(f"CREATE TABLE f AS SELECT * FROM read_parquet('{g}/fact_repo_month/*.parquet')")
    c.sql(f"CREATE TABLE pkg AS SELECT * FROM read_parquet('{g}/dim_package/*.parquet')")
    c.sql(f"CREATE TABLE rel AS SELECT * FROM read_parquet('{g}/fact_package_release/*.parquet')")
    c.sql(f"CREATE TABLE repo AS SELECT * FROM read_parquet('{g}/dim_repo/*.parquet') WHERE is_current")
    # same per-month inputs as sql/duckdb/03
    c.sql("""
      CREATE TABLE base AS
      WITH pub AS (
        SELECT p.repo_id, r.month_sk, count(*) AS new_pub
        FROM rel r JOIN pkg p USING (package_sk)
        WHERE r.publisher_is_new AND p.repo_id IS NOT NULL GROUP BY ALL)
      SELECT f.repo_id, f.month_sk, f.month, f.months_since_first_event, f.months_in_window,
             f.new_controllers, f.control_events, f.new_controller_control_share, f.pushes,
             f.top_pusher_share, f.top_pusher_login, f.members_added, coalesce(pub.new_pub, 0) AS new_pub,
             lag(f.months_since_last_control) OVER (PARTITION BY f.repo_id ORDER BY f.month_sk) AS prev_gap,
             arg_max(f.top_pusher_login, f.top_pusher_pushes) OVER (
               PARTITION BY f.repo_id ORDER BY f.month_sk ROWS BETWEEN 12 PRECEDING AND 1 PRECEDING) AS prior_tp
      FROM f LEFT JOIN pub USING (repo_id, month_sk)""")
    case_id = c.sql(f"SELECT repo_id FROM repo WHERE lower(repo_name) = '{CASE}'").fetchone()[0]

    out = []
    for name, over in VARIANTS:
        p = {**BASE, **over}
        w = p["w"]
        c.sql(f"""
          CREATE OR REPLACE TABLE s AS
          WITH m AS (
            SELECT repo_id, month_sk, month,
              months_since_first_event >= {p['est']} AND months_in_window >= {p['est']} AS est,
              new_controllers > 0 AND (prev_gap >= {p['gap'] - 1} OR prev_gap IS NULL) AS h,
              new_controllers > 0 AND control_events >= {p['min_ctrl']}
                AND new_controller_control_share >= {p['share']} AS n,
              pushes >= {p['tp_min']} AND top_pusher_share >= {p['tp_share']} AND prior_tp IS NOT NULL
                AND lower(top_pusher_login) <> lower(prior_tp) AS t,
              new_pub > 0 AS pb,
              members_added > 0 AS mb
            FROM base)
          SELECT repo_id, month, est,
            {w[0]} * bool_or(est AND h)  OVER t3::INT + {w[1]} * bool_or(est AND n)  OVER t3::INT
          + {w[2]} * bool_or(est AND t)  OVER t3::INT + {w[3]} * bool_or(est AND pb) OVER t3::INT
          + {w[4]} * bool_or(est AND mb) OVER t3::INT AS score
          FROM m WINDOW t3 AS (PARTITION BY repo_id ORDER BY month_sk ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)""")
        es_score, es_month = c.sql(f"""
          SELECT score, month FROM s WHERE repo_id = {case_id} AND month IN ('2018-09', '2018-10')
          ORDER BY score DESC, month LIMIT 1""").fetchone()
        n_ge, n_est = c.sql(f"""
          SELECT count(*) FILTER (WHERE score >= {es_score}), count(*) FROM s
          WHERE est AND month = '{es_month}'""").fetchone()
        share_months = c.sql(f"""
          SELECT avg((score >= {es_score})::INT) FROM s WHERE est AND month BETWEEN '2016-01' AND '2019-12'
        """).fetchone()[0]
        out.append({"variant": name, "es_score": es_score, "es_max": sum(w), "es_month": es_month,
                    "repos_ge_es": n_ge, "established_repos": n_est,
                    "pct_ge_es": round(100 * n_ge / n_est, 3),
                    "months_ge_es_pct": round(100 * share_months, 3)})

    path = ROOT / "data/score_sensitivity.csv"
    with open(path, "w", newline="") as fh:
        wr = csv.DictWriter(fh, fieldnames=list(out[0].keys()))
        wr.writeheader()
        wr.writerows(out)
    print(f"{'variant':<30} {'es':>3}/{'max':<3} {'repos>=es':>9} {'of':>6} {'%':>7} {'all months %':>12}")
    for r in out:
        print(f"{r['variant']:<30} {r['es_score']:>3}/{r['es_max']:<3} {r['repos_ge_es']:>9} "
              f"{r['established_repos']:>6} {r['pct_ge_es']:>7} {r['months_ge_es_pct']:>12}")
    print(f"\nwrote {path}")


if __name__ == "__main__":
    main()
