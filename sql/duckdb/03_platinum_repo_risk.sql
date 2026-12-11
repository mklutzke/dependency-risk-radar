-- =====================================================================
-- DuckDB 03  Platinum: repo_risk = takeover-risk score per repo x month
-- Reads Gold Parquet (data/gold/, from pipeline/03) and writes
--   data/platinum/repo_risk.parquet   one row per repo x as_of_month
-- Run from the repo root (create data/platinum/ first; DuckDB won't):
--   duckdb data/drr.duckdb < sql/duckdb/03_platinum_repo_risk.sql
--
-- Each month gets five signals. A repo's score at as_of_month m is the
-- weighted count of signals that fired in m-2 .. m (trailing 3 months).
-- All signals need an ESTABLISHED repo: >= 12 months since its first event
-- and >= 12 months into the loaded window (new_controller is "first control
-- within the loaded history", so the first year of the window can't score).
--
--   handoff (3)     control resumes, by a NEW controller, after >= 6 months
--                   with no control at all (event-stream, Sep 2018)
--   new_ctrl (2)    a new controller did >= half of the month's control
--                   events (>= 3 of them)
--   top_pusher (2)  the month's top pusher (>= 3 pushes, >= half) is not the
--                   top pusher of the previous 12 months
--   publisher (2)   an npm package of the repo was published by a first-time
--                   publisher (fact_package_release.publisher_is_new)
--   member (1)      someone was given write access (MemberEvent added)
-- Separate from the score: abandoned = no control for >= 24 months.
-- =====================================================================
CREATE OR REPLACE TABLE f    AS SELECT * FROM read_parquet('data/gold/fact_repo_month/*.parquet');
CREATE OR REPLACE TABLE pkg  AS SELECT * FROM read_parquet('data/gold/dim_package/*.parquet');
CREATE OR REPLACE TABLE rel  AS SELECT * FROM read_parquet('data/gold/fact_package_release/*.parquet');
CREATE OR REPLACE TABLE repo AS SELECT * FROM read_parquet('data/gold/dim_repo/*.parquet');
CREATE OR REPLACE TABLE dmon AS SELECT * FROM read_parquet('data/gold/dim_month/*.parquet');

-- first-time npm publishers per repo x month
CREATE OR REPLACE TABLE pub AS
SELECT p.repo_id, r.month_sk,
       count(*)                                         AS new_publisher_releases,
       list(DISTINCT r.package || '@' || r.version || ' by ' || r.publisher
            ORDER BY r.package || '@' || r.version || ' by ' || r.publisher) AS publisher_evidence
FROM rel r JOIN pkg p USING (package_sk)
WHERE r.publisher_is_new AND p.repo_id IS NOT NULL
GROUP BY ALL;

-- one row per repo x month with the five monthly signals
CREATE OR REPLACE TABLE sig AS
WITH base AS (
  SELECT f.*,
         coalesce(pub.new_publisher_releases, 0) AS new_publisher_releases,
         pub.publisher_evidence,
         f.months_since_first_event >= 12 AND f.months_in_window >= 12 AS established,
         lag(f.months_since_last_control) OVER (PARTITION BY f.repo_id ORDER BY f.month_sk) AS prev_ctrl_gap,
         arg_max(f.top_pusher_login, f.top_pusher_pushes) OVER (
           PARTITION BY f.repo_id ORDER BY f.month_sk
           ROWS BETWEEN 12 PRECEDING AND 1 PRECEDING)  AS prior_top_pusher
  FROM f LEFT JOIN pub USING (repo_id, month_sk)
)
SELECT *,
  -- prev_ctrl_gap = months from the last control event to the previous month,
  -- NULL if the repo never had one: then >= 12 months without control (established)
  established AND new_controllers > 0
    AND (prev_ctrl_gap >= 5 OR prev_ctrl_gap IS NULL)                        AS s_handoff,
  established AND new_controllers > 0 AND control_events >= 3
    AND new_controller_control_share >= 0.5                                  AS s_new_ctrl,
  established AND pushes >= 3 AND top_pusher_share >= 0.5
    AND prior_top_pusher IS NOT NULL
    AND lower(top_pusher_login) <> lower(prior_top_pusher)                   AS s_top_pusher,
  established AND new_publisher_releases > 0                                 AS s_publisher,
  established AND members_added > 0                                          AS s_member
FROM base;

-- evidence text per month (only for months where something fired)
CREATE OR REPLACE TABLE sig_ev AS
SELECT *,
  list_filter([
    CASE WHEN s_handoff THEN month || ' handoff: ' || array_to_string(new_controller_logins, ',')
         || ' after ' || coalesce(CAST(prev_ctrl_gap + 1 AS VARCHAR), '12+') || ' months without control' END,
    CASE WHEN s_new_ctrl THEN month || ' new controller(s) ' || array_to_string(new_controller_logins, ',')
         || ' did ' || CAST(round(100 * new_controller_control_share) AS INT) || '% of control' END,
    CASE WHEN s_top_pusher THEN month || ' top pusher ' || top_pusher_login || ' ('
         || CAST(round(100 * top_pusher_share) AS INT) || '%), before: ' || prior_top_pusher END,
    CASE WHEN s_publisher THEN month || ' new npm publisher: ' || array_to_string(publisher_evidence, '; ') END,
    CASE WHEN s_member THEN month || ' write access: ' || array_to_string(members_added_logins, ',') END
  ], x -> x IS NOT NULL) AS month_evidence
FROM sig;

CREATE OR REPLACE TABLE repo_risk AS
WITH w AS (
  SELECT s.*,
    bool_or(s_handoff)    OVER t3 AS w_handoff,
    bool_or(s_new_ctrl)   OVER t3 AS w_new_ctrl,
    bool_or(s_top_pusher) OVER t3 AS w_top_pusher,
    bool_or(s_publisher)  OVER t3 AS w_publisher,
    bool_or(s_member)     OVER t3 AS w_member,
    flatten(list(month_evidence) OVER t3) AS evidence
  FROM sig_ev s
  WINDOW t3 AS (PARTITION BY repo_id ORDER BY month_sk ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
)
SELECT
  w.repo_sk, w.repo_id, cur.repo_name, w.month_sk AS as_of_month_sk, w.month AS as_of_month,
  3 * w_handoff::INT + 2 * w_new_ctrl::INT + 2 * w_top_pusher::INT
    + 2 * w_publisher::INT + 1 * w_member::INT                     AS risk_score,
  list_filter(['handoff', 'new_ctrl', 'top_pusher', 'publisher', 'member'],
              (x, i) -> [w_handoff, w_new_ctrl, w_top_pusher, w_publisher, w_member][i])  AS signals,
  w.evidence,
  w.months_since_last_control >= 24                                AS abandoned,
  w.established, w.events, w.control_events, w.months_since_last_event, w.months_since_last_control,
  w.days_since_release, pk.n_packages, pk.best_download_rank, pk.packages
FROM w
JOIN (SELECT repo_id, repo_name FROM repo WHERE is_current) cur USING (repo_id)
LEFT JOIN (SELECT repo_id, count(*) AS n_packages, min(download_rank) AS best_download_rank,
                  list(package ORDER BY download_rank)[1:5] AS packages
           FROM pkg WHERE repo_id IS NOT NULL GROUP BY repo_id) pk USING (repo_id);

COPY (SELECT * FROM repo_risk ORDER BY repo_id, as_of_month_sk)
  TO 'data/platinum/repo_risk.parquet' (FORMAT parquet);

-- Monthly signals that fired (sparse), for "ask it twice": pipeline/10 loads
-- these into Atlas and recomputes the score in MQL from them alone.
COPY (
  SELECT repo_id, month_sk, month,
         CAST(substr(month, 1, 4) AS INT) * 12 + CAST(substr(month, 6, 2) AS INT) - 1 AS month_idx,
         s_handoff::INT AS handoff, s_new_ctrl::INT AS new_ctrl, s_top_pusher::INT AS top_pusher,
         s_publisher::INT AS publisher, s_member::INT AS member
  FROM sig WHERE s_handoff OR s_new_ctrl OR s_top_pusher OR s_publisher OR s_member
  ORDER BY repo_id, month_sk
) TO 'data/platinum/repo_month_signals.parquet' (FORMAT parquet);

-- How often each signal and score fires (established repo-months only)
SELECT count(*) AS repo_months,
       round(avg(w_handoff::INT), 4) AS handoff, round(avg(w_new_ctrl::INT), 4) AS new_ctrl,
       round(avg(w_top_pusher::INT), 4) AS top_pusher, round(avg(w_publisher::INT), 4) AS publisher,
       round(avg(w_member::INT), 4) AS member
FROM (SELECT repo_id, established,
             bool_or(s_handoff) OVER t3 AS w_handoff, bool_or(s_new_ctrl) OVER t3 AS w_new_ctrl,
             bool_or(s_top_pusher) OVER t3 AS w_top_pusher, bool_or(s_publisher) OVER t3 AS w_publisher,
             bool_or(s_member) OVER t3 AS w_member
      FROM sig WINDOW t3 AS (PARTITION BY repo_id ORDER BY month_sk ROWS BETWEEN 2 PRECEDING AND CURRENT ROW))
WHERE established;

SELECT risk_score, count(*) AS repo_months, round(count(*) / sum(count(*)) OVER (), 4) AS share
FROM repo_risk WHERE established GROUP BY risk_score ORDER BY risk_score;

-- The case study must score: event-stream, Jul 2018 - Dec 2018
SELECT as_of_month, risk_score, signals, evidence
FROM repo_risk WHERE lower(repo_name) = 'dominictarr/event-stream'
  AND as_of_month BETWEEN '2018-07' AND '2018-12' ORDER BY as_of_month;
