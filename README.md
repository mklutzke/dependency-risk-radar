# Dependency Risk Radar

*Detecting risks in open-source packages, before they become incidents.*

**Problem.** Platform, security and OSPO teams depend on thousands of npm packages but only learn about risk when an advisory is published. Takeovers like event-stream (2018) and xz Utils (2024) started with a **change in who controls a project**, and that change was visible in public GitHub and npm activity first.

**What this builds.** A pipeline over every repo behind npm's 17,338 high-impact packages that turns five years of GitHub events (2015–2019) and the full npm publisher history into a monthly control timeline per repo. It ranks the repos whose control just changed hands, with the evidence. A live layer applies the same idea to the last 24 hours of 2026 data. Claude answers questions about it over the MongoDB MCP server.

## Architecture (as built)

```
BATCH, 2015-2019 (Google Cloud)
  GH Archive hourly .json.gz --> GCS Bronze: raw files + manifest   757 GiB, 43,796 hourly files
                                  |
                                  v  Spark on GKE (5 x e2-standard-4), regex prefilter
                              Silver: 27.5M events on 9,745 target repos (keyed on repo.id)
                                  |
                                  v  Spark
  npm registry (3.46M releases) -> Gold star schema: fact_repo_month (338k rows, dense), dim_repo (SCD2),
                                  dim_month (coverage from manifest), dim_package, fact_package_release
                                  |
                                  v  DuckDB
  deps.dev advisories (BigQuery) -> Platinum: risk score per repo x month + evidence; backtest
                                  |
                                  v
                              MongoDB Atlas (repos, signals, labels, live alerts) --> Claude via MongoDB MCP
                                  ^                         ask it twice: score recomputed in MQL = DuckDB
LIVE, 2026 (Cloud Shell)          |
  OpenDigger hourly files --> poller (target filter) --> Spark Structured Streaming --> alerts
AI STEP
  Silver issue/PR text --> Claude Haiku labels (skills/issue-labeling) --> checked against hand labels
```

Five layers, each with checks that must pass: **Bronze** (lines read = manifest lines, every landed hour read once), **Silver** (event id unique, prefilter id = parsed id, parse failures counted), **Gold** (monthly totals reconcile to Silver, one row per repo × month, every landed hour present), **Platinum** (backtest; one score equal in DuckDB SQL and Atlas MQL), **live** (exactly-once per micro-batch through the checkpoint).

## Findings

Details, sensitivity analysis and caveats are in **[`docs/SCORING.md`](docs/SCORING.md)**.

1. **event-stream scores the maximum (10) in Sep 2018, two months before disclosure.** right9ctrl is given write access, takes over after 11 months with no control events, does 92% of control, makes 100% of pushes and publishes 3.3.5 as a new npm publisher. It was **one of 3 of 6,050 established repos** at 10 that month.
2. **The score was designed from that case, so (1) is a sanity check, not validation.** What holds up: no single weight, threshold or signal drives it. Event-stream stays in the **top 0.4% under 17 variants**.
3. **It detects handoffs, not intent.** At the maximum it found **56 complete handoffs in 2016–2019** (about one a month among ~7,000 repos); event-stream was the one malicious case. The other two at 10 in its month have no advisories.
4. **It does not predict ordinary vulnerabilities.** On 192 GHA advisories the raw lift is 1.7×, but repos with advisories are far busier; compared with equally busy repos, lift ≈ 1.
5. **Live data: GH Archive collapsed in 2026, OpenDigger didn't.** For the same hours, GH Archive has ~2% of its 2024 volume and no pushes; OpenDigger has 99.4% of all events seen in either archive (2.2× GH Archive's 2024 rate). GitHub now strips merge details from event payloads, so merges are invisible in any archive.
6. **Live layer, last 24 hours:** 94k events and 77 npm releases checked. Its first run flagged 3 "new publishers" that were all projects moving to CI (npm trusted publishing), a false-positive class 2015–2019 couldn't show. These are now recognised as info-level.
7. **Ask it twice:** the score recomputed in MongoDB from the monthly signals alone matches DuckDB on all **29,016** scored repo-months (0 mismatches).
8. **AI step: Claude Haiku vs 200 hand labels: 96% agreement, κ = 0.64 (substantial).** Read kappa, not accuracy: 190 of 200 hand labels are `other`, so always guessing `other` scores 95%. Claude found 6 of 8 security reports (precision 0.86). Its main error is over-calling `maintenance_concern` on release requests (4 of 8 disagreements). The rare labels have 1 hand example each, too few to judge. Hand labels were not revised after seeing Claude's answers. Across all 2,000 texts: 71 security reports, 36 maintenance concerns, 20 maintainer changes (`data/labels/agreement.json`, `disagreements.csv`).

## How to run

Everything reads secrets from the environment or `.env` (git-ignored). Each step's output is the next step's input.

**0. Local tests (no cloud).** Needs `pip install -r requirements.txt` and Java 11/17 for pyspark.

```bash
python tests/test_pipeline_local.py      # Bronze + Silver on synthetic hours (incl. the month-overwrite regression)
python tests/test_gold_local.py          # Gold on a known-answer scenario + a missing-hours negative test
python tests/test_live_local.py          # poller + Structured Streaming alerts, exactly-once
python tests/test_claude_labels_local.py # labeling against a stub API
```

**1. Reference data (laptop).**

```bash
python pipeline/00_npm_history.py --budget 500             # rerun until it prints the summary
GITHUB_TOKEN=... python pipeline/00b_resolve_repo_ids.py   # read-only token from your env
```

**2. Batch on GKE (Cloud Shell).** The cluster bills until torn down: about $0.70/hour. Measured Spark time for 2015–2018 was 1.8 h (2019 not recorded, estimated at ~45 min), plus landing and Gold.

```bash
export PROJECT_ID=... BUCKET=... BILLING_ACCOUNT=...
bash infra/01_gcp_setup.sh               # once: bucket + $50 gross-cost budget alert + service account roles (01b)
bash infra/00_quota_check.sh             # CPU / disk quota that sizes the cluster
gcloud storage cp data/target_repos.csv data/npm_packages.csv data/npm_releases.csv gs://$BUCKET/ref/
bash infra/02_build_image.sh             # Spark image -> Artifact Registry (rerun after pipeline/ changes)
bash infra/03_gke_up.sh                  # 5 x e2-standard-4
for Y in 2015 2016 2017 2018 2019; do bash infra/04_land_job.sh $Y-01-01 $Y-12-31 & done; wait   # Bronze
for Y in 2015 2016 2017 2018 2019; do                                                            # Silver
  bash infra/05_spark_job.sh silver-$Y -- --bronze "gs://$BUCKET/bronze/gharchive/$Y/*/*.json.gz" \
    --manifest "gs://$BUCKET/bronze/gharchive/_manifest" --targets "gs://$BUCKET/ref/target_repos.csv" \
    --out "gs://$BUCKET/silver" || break; done
SPARK_SCRIPT=03_gold.py bash infra/05_spark_job.sh gold -- \
  --silver "gs://$BUCKET/silver" --manifest "gs://$BUCKET/bronze/gharchive/_manifest" \
  --targets "gs://$BUCKET/ref/target_repos.csv" --packages "gs://$BUCKET/ref/npm_packages.csv" \
  --releases "gs://$BUCKET/ref/npm_releases.csv" --out "gs://$BUCKET/gold"
bash infra/99_teardown.sh                # delete the cluster, list anything still billing
```

**3. Score, backtest, ask it twice (laptop).** Copy Gold to `data/gold/`. Run `sql/bigquery/04_advisories.sql` block A in the BigQuery console (sandbox, no billing) and save it as `data/advisories.csv`.

```bash
mkdir -p data/platinum
duckdb data/drr.duckdb < sql/duckdb/03_platinum_repo_risk.sql   # Platinum score
duckdb data/drr.duckdb < sql/duckdb/04_backtest.sql             # backtest, case study, ranked list
python eda/04_score_sensitivity.py                               # 17 variants
python pipeline/10_load_atlas.py                                 # Atlas (MONGODB_URI) + ask it twice
```

**4. AI step.** Draw the sample in Cloud Shell; label and run Claude on the laptop (`ANTHROPIC_API_KEY`).

```bash
python3 pipeline/08_label_sample.py      # -> data/labels/sample.csv (hand) + claude.csv
python pipeline/09_claude_labels.py label && python pipeline/09_claude_labels.py check
python pipeline/10_load_atlas.py         # reload, now with text_labels
```

**5. Live layer (Cloud Shell, local-mode Spark, runs only while used).**

```bash
pip install --user pyspark==3.5.3 pymongo
mkdir -p data/gold && for T in dim_package fact_package_release fact_repo_month; do
  gcloud storage cp -r "gs://$BUCKET/gold/$T" data/gold/; done
python3 pipeline/06_live_poll.py fetch --last 24     # last 24 OpenDigger hours, filtered (~25 min)
python3 pipeline/07_live_stream.py --idle-stop 120   # pane 1 (with MONGODB_URI exported)
python3 pipeline/06_live_poll.py replay --pace 8     # pane 2
```

**6. Demo:** Claude Desktop + MongoDB MCP server, read-only. See [`docs/DEMO.md`](docs/DEMO.md).

**EDA (week 8):** `eda/01`, `eda/02`, `sql/duckdb/01–02`, `sql/bigquery/01–03` (run in the BigQuery sandbox; always dry-run first). `eda/03_opendigger_coverage.py` measures the live sources.

## Query index

| Query | Where | What it does | Result / performance |
|---|---|---|---|
| event-stream control case | `sql/bigquery/02_event_stream_case.sql` | window functions over GH Archive: who pushes, merges and is added, per month | the week 8 case study |
| Bronze → Silver prefilter | `pipeline/02_silver_events.py` | regex on raw text against a broadcast set of 9,745 ids *before* JSON parsing; explicit schema; dedupe on event id | keeps 1.3% of lines; **same output, 1.3× faster** (301 s vs 398 s for a month). The rest is reading and gunzip: one task per file, because gzip can't be split |
| Gold dense grid + new controller | `pipeline/03_gold.py` | first control event per (repo, account) within the loaded history; dense repo × month grid; carry-forward windows; SCD2 names | 338k rows, reconciles to Silver per month; 10 min on 5 nodes |
| Coverage from the manifest | `pipeline/03_gold.py` (`dim_month`) | hours landed / hours in month, from the landing manifest | catches single-hour 404s the BigQuery day flags miss |
| Platinum risk score | `sql/duckdb/03_platinum_repo_risk.sql` | `lag`, `arg_max` over the previous 12 months, `bool_or` over the trailing 3, evidence strings | 338k repo-months in ~6 s |
| Backtest | `sql/duckdb/04_backtest.sql` | `as_of_month < disclosed`; base rate over all established repo-months; activity-matched tiers | raw lift 1.7×, matched ≈ 1 |
| Advisories | `sql/bigquery/04_advisories.sql` | `UNNEST(Packages)`, one snapshot partition (`SnapshotAt = snap`) | 3,954 rows; scans one snapshot only |
| Ask it twice (MQL) | `sql/mongodb/01_score_from_signals.json` | `$unwind` each signal over its 3 months, `$group` max, weighted sum | 29,016 = 29,016, 0 mismatches |
| Sensitivity | `eda/04_score_sensitivity.py` | the score under 17 weight / threshold / signal variants | event-stream top 0.4% in all |
| Live coverage | `eda/03_opendigger_coverage.py` | same hours from both archives: volume, id overlap, payload fields | OpenDigger 99.4% of union |

## Repo layout

| Path | What it is |
|---|---|
| `pipeline/00_npm_history.py`, `00b_resolve_repo_ids.py` | npm version history (publisher per release) → target repos; stable GitHub `repo_id` per repo |
| `pipeline/01_land_gharchive.py` | Bronze: hourly files → GCS as-is + manifest (bytes, sha256, lines) |
| `pipeline/02_silver_events.py` | Spark: Bronze → Silver (prefilter, schema, bots, control events, dedupe, checks; `events_spill/` so runs never overwrite each other's months) |
| `pipeline/03_gold.py` | Spark: Silver → Gold star schema with reconcile checks |
| `pipeline/06_live_poll.py`, `07_live_stream.py` | Live layer: OpenDigger → target-repo files → Structured Streaming alerts → files / Atlas |
| `pipeline/08_label_sample.py`, `09_claude_labels.py` | AI step: samples, Claude labels, agreement |
| `pipeline/10_load_atlas.py` | Atlas load + ask it twice |
| `sql/` | BigQuery (EDA, advisories), DuckDB (EDA, Platinum, backtest), MongoDB (MQL score) |
| `eda/` | EDA scripts, OpenDigger coverage, score sensitivity |
| `infra/` | `00` quota · `01` bucket + budget · `01b` service account roles · `02` image · `03` GKE · `04` landing Job · `05` Spark job · `99` teardown · `spark-image/` |
| `skills/issue-labeling/SKILL.md` | label definitions = the Claude prompt (agent instructions); see also `CLAUDE.md` |
| `tests/` | local tests with known answers for every pipeline step |
| `docs/` | `SCORING.md`, `DEMO.md`, `ROADMAP.md`, slides, charts |
| `data/`, `live/` | local outputs, **git-ignored** |

## Data sources

| Source | What | How obtained | Size / rate |
|---|---|---|---|
| GH Archive | every public GitHub event, hourly gzipped JSON | data.gharchive.org; `githubarchive` BigQuery dataset for EDA | 757 GiB for 2015–2019 (43,796 hours, 28 missing upstream). Unusable after Oct 2026 (~2% of 2024 volume) |
| OpenDigger | GH Archive-compatible hourly archive (since 2026-09-06) | gharchive.open-digger.net (the .cn address redirects) | ~400–500 MB and ~600k events per hour |
| npm registry | manifests and full version history: repository, maintainers, publisher per release | registry.npmjs.org public API | 17,338 high-impact packages (npm-high-impact 1.13.0), 3.46M releases |
| GitHub GraphQL | stable repo id, current name, archived | api.github.com (read-only token) | 9,831 of 9,997 repos resolved |
| deps.dev | OSV/GHSA advisories per npm package | `bigquery-public-data.deps_dev_v1` (sandbox) | 3,954 rows for our packages |

All public. deps.dev data is CC-BY 4.0. No data is committed to this repo.

## Limitations

- The score sees **handoffs**, not credential theft (eslint-scope, 2018) and not intent. A person reads the evidence.
- Gold covers **2015–2019**; the live layer can only use signals that need no recent GitHub history (write access, npm publisher).
- GitHub's 2025 payload changes hide **merges** in all event archives.
- One takeover-type incident in the window (event-stream): the backtest can't measure recall for takeovers.
- Streaming was planned on GH Archive / OpenDigger history; it was built as a replay of the last 24 OpenDigger hours (a `--follow` mode for a continuous live run is a small addition).

## Service accounts

Cloud Build (`02`) and the GKE nodes (`03`–`05`) run as the project's Compute Engine default service account, which new projects give no roles. `infra/01b` grants only what's needed:

| Role | Scope | Why |
|---|---|---|
| `roles/cloudbuild.builds.builder` | project | Cloud Build reads the uploaded source, writes logs, pushes the image |
| `roles/artifactregistry.reader` | project | nodes pull the Spark image |
| `roles/logging.logWriter`, `roles/monitoring.metricWriter` | project | node logs and metrics |
| `roles/storage.objectAdmin` | `gs://$BUCKET` only | landing Job and Spark read and write Bronze, Silver and Gold |

Without them, `02` fails with `...-compute@developer.gserviceaccount.com does not have storage.objects.get access`. If `02` first fails with `PERMISSION_DENIED: Caller does not have required permission to use project`, the Cloud Build API was enabled moments ago; wait a few minutes. No key files anywhere: pods get credentials from the node's metadata server.

## Secrets and cost

- No keys, tokens or connection strings in the repo: `.env` is git-ignored and every script reads from the environment without printing values. The MCP config lives in Claude Desktop's settings, outside the repo.
- Cost (estimated, check the billing console): a few dollars of GKE for the batch run, plus the bucket (~$0.50/day for 757 GiB) until grading. BigQuery ran in the free sandbox; Atlas M0 is free. `infra/99_teardown.sh --everything` deletes the bucket and image after grading.
