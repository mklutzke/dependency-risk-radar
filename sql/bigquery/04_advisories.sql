-- =====================================================================
-- 04  Advisories for the high-impact npm packages -> data/advisories.csv
--     (backtest labels: fact_advisory in Gold/Platinum)
--
-- Uses the same uploaded table as 03: <your_project>.drr.npm_packages.
-- (BigQuery sandbox tables expire after 60 days. If it's gone, re-upload
-- data/npm_packages.csv with auto-detect schema.)  Replace `YOUR_PROJECT`.
--
-- deps.dev tables are partitioned by SnapshotAt: ALWAYS filter on one snapshot.
-- If a column name errors, list the real ones with:
--   SELECT column_name, data_type
--   FROM `bigquery-public-data.deps_dev_v1.INFORMATION_SCHEMA.COLUMNS`
--   WHERE table_name = 'Advisories';
--
-- HOW TO RUN: highlight the DECLARE line PLUS one block, "Run selection".
-- DRY-RUN first (bytes estimate top right). Block A: Save results ->
-- CSV (local file) -> data/advisories.csv.
-- =====================================================================

DECLARE snap TIMESTAMP DEFAULT (
  SELECT MAX(Time) FROM `bigquery-public-data.deps_dev_v1.Snapshots`
);

-- A) One row per (advisory, package) for our packages     -> data/advisories.csv
--    kind: MAL = malicious-package report (OpenSSF), GHSA = GitHub advisory,
--    CVE / other. The same incident can appear under several IDs; Platinum
--    keeps the earliest disclosure per package.
SELECT
  p.Name                                         AS package,
  a.Source                                       AS source,
  a.SourceID                                     AS source_id,
  CASE
    WHEN STARTS_WITH(a.SourceID, 'MAL-')  THEN 'MAL'
    WHEN STARTS_WITH(a.SourceID, 'GHSA-') THEN 'GHSA'
    ELSE REGEXP_EXTRACT(a.SourceID, r'^[A-Za-z]+')
  END                                            AS kind,
  a.Title                                        AS title,
  a.Severity                                     AS severity,
  a.CVSS3Score                                   AS cvss3,
  a.Disclosed                                    AS disclosed,
  TO_JSON_STRING(p.AffectedVersions)             AS affected_versions
FROM `bigquery-public-data.deps_dev_v1.Advisories` AS a,
     UNNEST(a.Packages) AS p
JOIN `YOUR_PROJECT.drr.npm_packages` AS np ON np.package = p.Name
WHERE a.SnapshotAt = snap
  AND p.System = 'NPM'
ORDER BY disclosed, package;


-- B) Sanity check of A: advisories per year and kind (2018 should include
--    event-stream; 2026 should be dominated by MAL, see 03 C2)
SELECT
  EXTRACT(YEAR FROM a.Disclosed)                 AS year,
  CASE
    WHEN STARTS_WITH(a.SourceID, 'MAL-')  THEN 'MAL'
    WHEN STARTS_WITH(a.SourceID, 'GHSA-') THEN 'GHSA'
    ELSE 'other'
  END                                            AS kind,
  COUNT(DISTINCT a.SourceID)                     AS advisories,
  COUNT(DISTINCT p.Name)                         AS packages_hit
FROM `bigquery-public-data.deps_dev_v1.Advisories` AS a,
     UNNEST(a.Packages) AS p
JOIN `YOUR_PROJECT.drr.npm_packages` AS np ON np.package = p.Name
WHERE a.SnapshotAt = snap
  AND p.System = 'NPM'
GROUP BY year, kind
ORDER BY year, kind;
