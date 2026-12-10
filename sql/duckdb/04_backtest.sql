-- =====================================================================
-- DuckDB 04  Backtest: did repo_risk flag a repo BEFORE its advisory?
-- Needs data/platinum/repo_risk.parquet (03), data/gold/dim_package and
-- data/advisories.csv (sql/bigquery/04 block A).
-- Run from the repo root:  duckdb data/drr.duckdb < sql/duckdb/04_backtest.sql
--
-- Unit = an incident: (repo, advisory kind, month first disclosed D).
-- Flagged = risk_score >= threshold in some as_of_month D-6 .. D-1, using
-- only data from before D (as_of_month < disclosed). Because a score covers
-- its trailing 3 months, signals from D-8 .. D-1 count.
-- Base rate = the same test for EVERY established repo and month, so
-- lift = recall / base_rate says how much better than flagging at random.
-- D runs 2016-07 .. 2020-01, so the whole lead window is inside the loaded
-- history and past the first year (repos aren't "established" before 2016).
-- =====================================================================
CREATE OR REPLACE TABLE rr  AS SELECT * FROM read_parquet('data/platinum/repo_risk.parquet');
CREATE OR REPLACE TABLE pkg AS SELECT * FROM read_parquet('data/gold/dim_package/*.parquet');

CREATE OR REPLACE TABLE adv AS
SELECT package, source_id, kind, title, severity,
       TRY_CAST(regexp_replace(disclosed, ' UTC$', '') AS TIMESTAMP) AS disclosed
FROM read_csv_auto('data/advisories.csv', all_varchar = true);

SELECT count(*) AS rows, count(disclosed) AS parsed_dates, count(DISTINCT source_id) AS advisories,
       count(DISTINCT package) AS packages FROM adv;

-- incidents, one per repo x kind x disclosure month
CREATE OR REPLACE TABLE inc AS
SELECT p.repo_id, a.kind, strftime(a.disclosed, '%Y-%m') AS d_month,
       CAST(strftime(date_trunc('month', a.disclosed) - INTERVAL 1 MONTH, '%Y%m') AS INT) AS anchor_sk,  -- D-1
       CAST(strftime(date_trunc('month', a.disclosed) - INTERVAL 6 MONTH, '%Y%m') AS INT) AS lo_sk,      -- D-6
       list(DISTINCT a.source_id) AS source_ids, list(DISTINCT a.package) AS packages,
       min(a.title) AS title
FROM adv a JOIN pkg p USING (package)
WHERE p.repo_id IS NOT NULL AND a.disclosed IS NOT NULL
  -- 2017-10-24 is GitHub's bulk import of older npm advisories, not a disclosure
  -- date (e.g. moment < 2.11.2, electron < 0.33.5, both fixed in 2015-16)
  AND strftime(a.disclosed, '%Y-%m-%d') <> '2017-10-24'
GROUP BY ALL;

-- for every repo x month m: highest score in m-5 .. m, whether all 6 months
-- were established, and how busy the repo was (control events in the 6 months).
-- Row m answers "flagged before D = m + 1?"
CREATE OR REPLACE TABLE lead6 AS
SELECT repo_id, repo_name, as_of_month_sk AS anchor_sk, as_of_month AS anchor_month,
       max(risk_score) OVER w6 AS max_score_6m,
       bool_and(established) OVER w6 AND count(*) OVER w6 = 6 AS eligible,
       sum(control_events) OVER w6 AS ctrl_6m
FROM rr WINDOW w6 AS (PARTITION BY repo_id ORDER BY as_of_month_sk ROWS BETWEEN 5 PRECEDING AND CURRENT ROW);

CREATE OR REPLACE TABLE bt AS
SELECT i.*, l.repo_name, l.max_score_6m, l.ctrl_6m
FROM inc i JOIN lead6 l USING (repo_id, anchor_sk)
WHERE l.eligible AND i.d_month BETWEEN '2016-07' AND '2020-01';

-- Incidents found vs. dropped (repo had no history, or not established)
SELECT kind, count(*) AS incidents_2016_07_to_2020_01,
       count(*) FILTER (WHERE (repo_id, anchor_sk) IN (SELECT (repo_id, anchor_sk) FROM bt)) AS testable
FROM inc WHERE d_month BETWEEN '2016-07' AND '2020-01' GROUP BY kind ORDER BY kind;

-- Headline: recall, base rate and lift by kind and threshold
WITH base AS (
  SELECT t.threshold, avg((max_score_6m >= t.threshold)::INT) AS base_rate
  FROM lead6, (VALUES (2), (3), (4), (5)) t(threshold)
  WHERE eligible AND anchor_month BETWEEN '2016-06' AND '2019-12'
  GROUP BY t.threshold
), hits AS (
  SELECT kind, t.threshold, count(*) AS incidents,
         count(*) FILTER (WHERE max_score_6m >= t.threshold) AS flagged
  FROM bt, (VALUES (2), (3), (4), (5)) t(threshold)
  GROUP BY kind, t.threshold
)
SELECT h.kind, h.threshold, h.incidents, h.flagged,
       round(h.flagged / h.incidents, 3) AS recall,
       round(b.base_rate, 3) AS base_rate,
       round((h.flagged / h.incidents) / nullif(b.base_rate, 0), 2) AS lift
FROM hits h JOIN base b USING (threshold)
ORDER BY h.kind, h.threshold;

-- Same test, activity-matched. Repos with advisories are far busier than the
-- average repo, and busy repos fire more signals, so compare within tiers of
-- control events in the 6-month window. Lift ~1 here means the raw lift above
-- came from activity, not risk.
WITH tiers AS (
  SELECT *, CASE WHEN ctrl_6m = 0 THEN '0' WHEN ctrl_6m < 30 THEN '1-29' ELSE '30+' END AS tier FROM lead6
), base AS (
  SELECT tier, t.threshold, avg((max_score_6m >= t.threshold)::INT) AS base_rate
  FROM tiers, (VALUES (3), (8)) t(threshold)
  WHERE eligible AND anchor_month BETWEEN '2016-06' AND '2019-12' GROUP BY ALL
), hits AS (
  SELECT tier, t.threshold, count(*) AS incidents, count(*) FILTER (WHERE max_score_6m >= t.threshold) AS flagged
  FROM (SELECT b.*, CASE WHEN ctrl_6m = 0 THEN '0' WHEN ctrl_6m < 30 THEN '1-29' ELSE '30+' END AS tier FROM bt b),
       (VALUES (3), (8)) t(threshold)
  GROUP BY ALL
)
SELECT h.threshold, h.tier AS control_events_6m, h.incidents, h.flagged,
       round(h.flagged / h.incidents, 3) AS recall, round(b.base_rate, 3) AS base_rate,
       round((h.flagged / h.incidents) / nullif(b.base_rate, 0), 2) AS lift
FROM hits h JOIN base b USING (tier, threshold)
ORDER BY h.threshold, h.tier;

-- Takeover-type incidents in the window, scored month by month before disclosure.
-- eslint-scope (Jul 2018) was a stolen npm token: same publisher, no GitHub
-- control change, and npm now links it to the eslint/js monorepo it later
-- moved into, so its Gold history is espree's, not eslint-scope's.
SELECT r.repo_name, r.as_of_month, r.risk_score,
       (SELECT count(*) FROM rr x WHERE x.as_of_month = r.as_of_month AND x.risk_score >= r.risk_score
          AND x.established) AS repos_scoring_this_high,
       (SELECT count(*) FROM rr x WHERE x.as_of_month = r.as_of_month AND x.established) AS established_repos,
       r.signals
FROM rr r
WHERE lower(r.repo_name) = 'dominictarr/event-stream' AND r.as_of_month BETWEEN '2018-08' AND '2018-11'
ORDER BY r.as_of_month;

-- How long the review list is: repos per month at each score level
SELECT round(avg(n8), 1) AS repos_per_month_score_8plus, round(avg(n10), 1) AS repos_per_month_score_10,
       round(avg(n_est)) AS established_repos_per_month
FROM (SELECT as_of_month, count(*) FILTER (WHERE risk_score >= 8) AS n8,
             count(*) FILTER (WHERE risk_score = 10) AS n10, count(*) FILTER (WHERE established) AS n_est
      FROM rr WHERE as_of_month BETWEEN '2016-01' AND '2019-12' GROUP BY as_of_month);

-- The flagged incidents themselves, with the highest-scoring month before D
-- (evidence for the findings slide)
SELECT b.kind, b.d_month AS disclosed, b.repo_name, r.as_of_month AS flagged_month, r.risk_score,
       b.source_ids[1] AS advisory, b.title, r.signals, r.evidence
FROM bt b
JOIN rr r ON r.repo_id = b.repo_id AND r.as_of_month_sk BETWEEN b.lo_sk AND b.anchor_sk
WHERE b.max_score_6m >= 3
QUALIFY row_number() OVER (PARTITION BY b.repo_id, b.kind, b.d_month
                           ORDER BY r.risk_score DESC, r.as_of_month_sk) = 1
ORDER BY r.risk_score DESC, b.d_month;

-- Ranked list at the end of the window (what a team would have seen in Dec 2019)
SELECT repo_name, risk_score, signals, best_download_rank, packages, evidence
FROM rr WHERE as_of_month = '2019-12' AND risk_score > 0
ORDER BY risk_score DESC, best_download_rank NULLS LAST
LIMIT 25;
