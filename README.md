# Dependency Risk Radar

*Detecting risks in open-source packages, before they become incidents.*

**Problem.** Platform, security and OSPO teams depend on thousands of npm packages but only learn about risk when an advisory is published. Takeovers like event-stream (2018) and xz Utils (2024) started with a change in who controls a project, and that change was visible in public GitHub activity first. This project builds a monthly health timeline for every repo behind npm's high-impact packages and ranks the ones whose control or activity just shifted, with the evidence.

## Architecture (target)

```
GH Archive (hourly JSON) ─┐
OpenDigger mirror (live) ─┤                 ┌─ Spark on GKE (batch backfill) ─┐
deps.dev (BigQuery) ──────┼─► Cloud Storage ┤                                  ├─► Parquet lake ─┬─► DuckDB (EDA, backtest)
npm registry API ─────────┘   (raw, as-is)  └─ Spark Structured Streaming ────┘  Bronze→Platinum  └─► MongoDB Atlas + Atlas Search ─► Claude via MongoDB MCP
                                                         Claude labels issue/PR text (Silver → Gold), checked against hand labels
```

See `docs/Week8_Checkin_Dependency_Risk_Radar.pptx` for the diagram, layers and data model.

## Repo layout

| Path | What it is |
|---|---|
| `eda/01_npm_package_universe.py` | npm high-impact package list → latest manifests → GitHub repo mapping, maintainer counts. Resumable (`--budget`) |
| `eda/03_opendigger_coverage.py` | Same hours from GH Archive and the OpenDigger mirror: volume, event-id overlap, target-repo events, payload completeness (stdlib only; run in Cloud Shell) |
| `eda/02_charts.py` | Turns CSVs in `data/` into PNGs in `docs/img/` (skips any CSV not there yet) |
| `sql/bigquery/01_gharchive_scale.sql` | GH Archive size and coverage per year/day (metadata, ~free) + event-type mix |
| `sql/bigquery/02_event_stream_case.sql` | event-stream 2018 case study, incl. window-function control metrics |
| `sql/bigquery/03_package_repo_join.sql` | npm vs deps.dev repo agreement, repo activity in GH Archive, advisories |
| `sql/duckdb/01_gha_hour_profile.sql` | Profile raw GH Archive hours straight from data.gharchive.org |
| `sql/duckdb/02_npm_packages_profile.sql` | Recomputes the npm numbers in SQL (must match the Python output) |
| `sql/bigquery/04_advisories.sql` | deps.dev advisories for our packages → `data/advisories.csv` (backtest labels) |
| `sql/duckdb/03_platinum_repo_risk.sql` | Platinum: takeover-risk score per repo × month from five Gold signals, with evidence → `data/platinum/repo_risk.parquet` |
| `eda/04_score_sensitivity.py` | Re-scores every repo-month under 17 weight/threshold/signal variants; event-stream's rank under each (`docs/SCORING.md` §5) |
| `docs/SCORING.md` | How the score works, how it was designed, what it does and doesn't show |
| `sql/duckdb/04_backtest.sql` | Did the score flag repos before their advisories? Raw and activity-matched lift, the event-stream case, ranked list |
| `pipeline/00_npm_history.py` | npm full version history → `npm_releases.csv` (publisher per release), `target_repos.csv` |
| `pipeline/00b_resolve_repo_ids.py` | GitHub GraphQL: stable `repo_id`, current name, archived, last push (needs `GITHUB_TOKEN` in env) |
| `pipeline/01_land_gharchive.py` | Bronze: hourly GH Archive files → GCS as-is + manifest (bytes, sha256, lines) |
| `pipeline/02_silver_events.py` | Spark: Bronze → Silver events for target repos (regex prefilter, explicit schema, dedupe, layer checks). Events created outside the run's own months go to `events_spill/`, so one run never overwrites another run's month |
| `pipeline/06_live_poll.py` | Live layer: OpenDigger hours → target-repo JSON lines (`fetch`), fed to the stream one by one (`replay`) |
| `pipeline/07_live_stream.py` | Spark Structured Streaming over those files: write-access and new-npm-publisher alerts vs Gold's history → files / Atlas |
| `pipeline/08_label_sample.py` | Draws the hand-label sample (200) and the Claude set (2,000) from Silver `issue_text`: 60% random, 40% keyword pool |
| `pipeline/09_claude_labels.py` | AI step: Claude Haiku labels the set with the prompt in `skills/issue-labeling`; agreement vs hand labels (accuracy, kappa, per label, by pool) |
| `pipeline/10_load_atlas.py` | Loads repos / signals / labels into Atlas, then **asks it twice**: the score recomputed in MQL (`sql/mongodb/01_score_from_signals.json`) vs DuckDB |
| `skills/issue-labeling/SKILL.md` | Label definitions and the Claude prompt (agent instructions) |
| `docs/DEMO.md` | MongoDB MCP server setup (read-only) and the demo questions |
| `pipeline/03_gold.py` | Spark: Silver → Gold star schema: `fact_repo_month` (dense repo × month), `dim_repo` (SCD2), `dim_actor`, `dim_month` (coverage from the landing manifest), `dim_package`, `fact_package_release`, with reconcile checks |
| `tests/` | Synthetic GH Archive hours + local tests of 01, 02 (`test_pipeline_local.py`) and 03 (`test_gold_local.py`) with known answers |
| `infra/` | `00` quota check · `01` bucket + budget alert · `01b` service account roles · `02` Spark image (Cloud Build) · `03` GKE cluster · `04` landing Job · `05` Spark job · `99` teardown |
| `infra/spark-image/` | Dockerfile: Spark 3.5.3 + GCS connector + pipeline code |
| `docs/` | Slides and chart images |
| `data/` | Local outputs, **git-ignored** (see Data sources) |

## How to run the EDA

```bash
pip install -r requirements.txt
python eda/01_npm_package_universe.py --workers 32 --budget 600   # rerun until it prints the summary
duckdb < sql/duckdb/02_npm_packages_profile.sql
duckdb < sql/duckdb/01_gha_hour_profile.sql
# BigQuery: run sql/bigquery/*.sql in the console (DRY-RUN first), save results as CSV into data/
python eda/02_charts.py
```

BigQuery runs in the free **sandbox** (no billing account). Always check the bytes estimate before running; select only needed columns, and query `payload` only on single-day tables.

## How to run the pipeline (in progress)

Local (no cloud):

```bash
pip install -r requirements.txt
python tests/test_pipeline_local.py                        # end-to-end test on synthetic hours
python tests/test_gold_local.py                            # Gold metrics on a hand-built scenario
python pipeline/00_npm_history.py --budget 500             # rerun until it prints the summary
GITHUB_TOKEN=... python pipeline/00b_resolve_repo_ids.py   # token from your env, never committed
```

Cloud (Cloud Shell recommended; it has gcloud, kubectl and python3):

```bash
export PROJECT_ID=... BUCKET=... BILLING_ACCOUNT=...
bash infra/01_gcp_setup.sh                 # once: bucket + $50 budget alert (gross cost) + 01b
bash infra/01b_service_accounts.sh         # IAM roles for builds and nodes (01 runs this; safe to rerun)
bash infra/00_quota_check.sh               # CPU / disk quota that sizes the cluster
gcloud storage cp data/target_repos.csv data/npm_packages.csv data/npm_releases.csv gs://$BUCKET/ref/
bash infra/02_build_image.sh               # Spark image -> Artifact Registry (rerun after code changes)
bash infra/03_gke_up.sh                    # 5 x e2-standard-4; BILLS until torn down
bash infra/04_land_job.sh 2018-09-01 2018-09-30           # Bronze, straight into GCS
bash infra/05_spark_job.sh silver-201809 -- \
  --bronze "gs://$BUCKET/bronze/gharchive/2018/09/*.json.gz" \
  --manifest "gs://$BUCKET/bronze/gharchive/_manifest" \
  --targets "gs://$BUCKET/ref/target_repos.csv" --out "gs://$BUCKET/silver"
# (one Silver run per year: 2015 ... 2019, same flags with the year's glob)
SPARK_SCRIPT=03_gold.py bash infra/05_spark_job.sh gold -- \
  --silver "gs://$BUCKET/silver" --manifest "gs://$BUCKET/bronze/gharchive/_manifest" \
  --targets "gs://$BUCKET/ref/target_repos.csv" --packages "gs://$BUCKET/ref/npm_packages.csv" \
  --releases "gs://$BUCKET/ref/npm_releases.csv" --out "gs://$BUCKET/gold"
bash infra/99_teardown.sh                  # delete the cluster, list anything still billing
```

Score and backtest (laptop, after copying Gold to `data/gold/` and saving `sql/bigquery/04` block A as `data/advisories.csv`):

```bash
mkdir -p data/platinum
duckdb data/drr.duckdb < sql/duckdb/03_platinum_repo_risk.sql
duckdb data/drr.duckdb < sql/duckdb/04_backtest.sql
```

Live layer (Cloud Shell, local-mode Spark; nothing runs 24/7):

```bash
pip install --user pyspark==3.5.3            # once; Cloud Shell has Java
mkdir -p data/gold && for T in dim_package fact_package_release fact_repo_month; do
  gcloud storage cp -r "gs://$BUCKET/gold/$T" data/gold/; done
gcloud storage cp "gs://$BUCKET/ref/target_repos.csv" data/
python3 pipeline/06_live_poll.py fetch --last 24          # last 24 OpenDigger hours -> live/staged (~25 min)
python3 pipeline/07_live_stream.py --idle-stop 120        # terminal 1: Structured Streaming, alerts -> live/alerts
python3 pipeline/06_live_poll.py replay --pace 8          # terminal 2: feed the hours one by one
```

**Service accounts.** Cloud Build (`02`) and the GKE nodes (`03`–`05`) both run as the project's Compute Engine default service account, `PROJECT_NUMBER-compute@developer.gserviceaccount.com`. Since mid-2024, new projects give that account no roles, so `01b` grants only what the pipeline needs:

| Role | Scope | Why |
|---|---|---|
| `roles/cloudbuild.builds.builder` | project | Cloud Build reads the uploaded source, writes logs, pushes the image |
| `roles/artifactregistry.reader` | project | nodes pull the Spark image |
| `roles/logging.logWriter`, `roles/monitoring.metricWriter` | project | node logs and metrics |
| `roles/storage.objectAdmin` | `gs://$BUCKET` only | landing Job and Spark read and write Bronze, Silver and Gold |

Without them, `02` fails with `...-compute@developer.gserviceaccount.com does not have storage.objects.get access`. Node OAuth scopes (`--scopes` in `03`) allow these calls but don't grant them. The account also needs the IAM roles. No key files are created; pods get credentials from the node's metadata server.

If `02` first fails with `PERMISSION_DENIED: Caller does not have required permission to use project`, the Cloud Build API was probably enabled moments ago. Wait a few minutes and rerun.

## Data sources

| Source | What | How obtained | Size / rate |
|---|---|---|---|
| GH Archive | every public GitHub event, hourly gzipped JSON | data.gharchive.org (HTTP) and `githubarchive` BigQuery public dataset | multiple TB compressed; 87,672 hourly files for 2015–2024 |
| OpenDigger mirror | same format, independent capture | gharchive.open-digger.cn, polled hourly | 1 file/hour |
| deps.dev | npm package→repo links, OSV advisories | `bigquery-public-data.deps_dev_v1` | snapshot tables |
| npm registry | package manifests: repository, maintainers, publisher | registry.npmjs.org public API | 17,338 high-impact packages (npm-high-impact 1.13.0) |

All public. deps.dev data is CC-BY 4.0. No data is committed to this repo.

## Secrets

No keys, tokens or connection strings in the repo. Put them in `.env` (git-ignored) and read them from the environment.
