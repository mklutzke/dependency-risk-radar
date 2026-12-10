# Final submission roadmap

First written Tue Dec 8, 2026. **Updated Wed Dec 9, 10:30 PM CT.** Due **Fri Dec 11, 11:59 PM CT**, so about 2 working days remain.

**Where the repo stands.** `main` is at `410f8e1`, clean and pushed. The batch pipeline is built and has run end to end in the cloud: Bronze → Silver → Gold on Spark/GKE over 2015–2019, then Platinum and the backtest in DuckDB. The GKE cluster is torn down; only the bucket (757 GiB, about $0.50/day) is billing. What's left: the live layer, the AI step, Atlas + MCP demo, the README rewrite and the recording.

## 1. Gap check: Canvas requirements and instructor feedback vs. the repo

| Requirement (source) | Now | Gap |
|---|---|---|
| End-to-end pipeline in the cloud, ≥3 class tools (Canvas, feedback) | **Spark on GKE, DuckDB, GCS.** BigQuery for EDA + advisories | MongoDB Atlas, Claude + MongoDB MCP |
| Big data: bigger than one machine **or** streaming through Spark (Canvas) | **Done:** 757 GiB of gzipped JSON landed (43,796 hourly files), parsed on 5 nodes (2018 alone: 479M lines) | Live layer adds Spark Structured Streaming on top |
| Spark on GKE on real history (feedback, Nov 17) | **Done:** 2015–2019, 27.5M Silver events, all layer checks pass | None |
| Bronze keeps the raw landed files (feedback) | **Done:** raw `.json.gz` in GCS + manifest (bytes, sha256, lines) | None |
| Live feed: measure OpenDigger, lean on npm publisher changes (feedback) | **Measured** (`eda/03`): OpenDigger has 99.4% of all events, 2.2× GH Archive's 2024 volume. GH Archive is ~2% of 2024 since Oct 2026. npm publisher change is a score signal | Build the live layer on OpenDigger + npm (section 2) |
| ≥5 meaty queries in the repo, a few shown with results (feedback, rubric 4) | EDA queries + Silver/Gold Spark checks + `duckdb/03` score (window functions) + `duckdb/04` backtest | Query index in README; note performance (prefilter 1.3× faster, same output) |
| AI step with its output checked (Canvas) | Not started. Silver `issue_text` is ready | Claude labels issue/PR text; agreement vs hand labels |
| Ask it twice (Canvas) | Done for EDA numbers; Gold events reconcile to Silver per month | Risk score in DuckDB SQL vs Atlas MQL |
| Search or streaming (Canvas) | Neither yet | **Streaming** = live layer. Atlas Search optional |
| Findings that close the loop (feedback, rubric 6) | **Done** (section 3) | Slides |
| Demo (MCP, app or live pipeline) (rubric 6) | None | Live layer → Atlas → Claude over MCP: "What changed hands in my dependencies in the last few hours?" |
| Agent instructions in the repo (feedback) | `CLAUDE.md` + this roadmap committed | `skills/` and the labeling prompt |
| README: problem, architecture, **how to run the pipeline** (Canvas) | Run steps for every built step; service accounts | Built architecture, query index, findings, data sources update |
| Recording, ~10 min in story order, ending with a repo walkthrough (Canvas, feedback) | Not started | Final deck + recording |
| Zip of materials, no secrets anywhere (Canvas) | n/a | Zip, plus a secret scan before submitting |

## 2. Decisions made Dec 9

**Batch window: 2015–2019.** The one-month test (Sep 2018) measured 15 GB landed and 5 min of Spark, half the estimate. Measured totals:

| Year | Hours | 404s | Silver events | Spark time |
|---|---|---|---|---|
| 2015 | 8,760 | 0 | 3.19M | 20 min |
| 2016 | 8,784 | 1 | 4.67M | 25 min |
| 2017 | 8,760 | 0 | 6.01M | 30 min |
| 2018 | 8,760 | 3 | 6.32M | 33 min |
| 2019 | 8,760 | 24 | 7.36M | not recorded (est. ~45 min) |

Gold: 60 months, all with coverage ≥ 95% (worst: 2019-09 at 97%), 7,510 repos, 338,276 repo-months, 10 min of Spark.

**Coverage comes from the landing manifest, not the BigQuery day flags.** The day flags miss single-hour 404s (e.g. 2018-10-21/22, during GitHub's outage) and flag 2015-12-31 as missing although the raw files exist.

**Streaming = a live layer on OpenDigger + npm, not a Structured Streaming replay of history.** GH Archive can't feed a 2026 demo (0 control events on targets per hour since Oct). OpenDigger can, with one loss: GitHub now strips PR payloads to URL, ID, number and head/base, so **merges and mergers are invisible** in any event archive. Gold's history ends in 2019 and backfilling OpenDigger's 3 months (~0.9 TB) is out of scope, so the live layer uses signals that need no recent GitHub history:

- **write access granted** (MemberEvent added) on a target repo
- **release or tag on a target repo** → look up that version's npm publisher and compare with Gold's npm history, which is complete to Dec 2026 (first-time publisher = the event-stream 3.3.5 pattern)

Design: a poller in Cloud Shell fetches each new OpenDigger hour (~400–500 MB, ~1 min), prefilters to target repos with the Silver regex and writes a small JSON-lines file; **Spark Structured Streaming** (local mode in Cloud Shell) reads new files as they land, raises alerts and writes them to Atlas next to each repo's history score. A **24-hour replay** through the same job guarantees content for the recording. Runs only while recording; nothing 24/7.

## 3. Findings so far (for the conclusions slides)

1. **event-stream scores the maximum (10) in Sep 2018, two months before disclosure.** right9ctrl is given write access, takes over after 11 months with no control events, does 92% of control, makes 100% of pushes and publishes 3.3.5 as a new npm publisher. **It was one of 3 repos of 6,050 established ones at score 10 that month.** The score was designed from this case, so this is a sanity check, not validation. See `docs/SCORING.md`: event-stream stays in the top 0.4% under 17 variants, and the other two score-10 repos that month look like ordinary handovers.
2. **The review list is short:** ~13 repos per month score ≥ 8, out of ~5,200 established (0.25%).
3. **The score does not predict ordinary vulnerabilities, and the slides say so.** Raw lift on 192 GHA advisories is 1.7× (threshold 3), but repos with advisories are much busier (median 24.5 control events in 6 months vs 3). Activity-matched, lift is ~1 (0.89 for the busiest tier). It detects control changes, not bugs.
4. **Most flags are legitimate handoffs** (e.g. marked in Dec 2017, express in Dec 2019). That is the demo question ("which deps changed hands?"); the evidence text is what lets a person triage.
5. **Data traps found and handled:** no MAL reports for our packages before 2023 (only 2 takeover incidents in the window: event-stream and eslint-scope); eslint-scope is a stolen npm token (no GitHub or publisher trace) and npm now links it to the eslint/js monorepo; 27 GHSA "disclosures" on 2017-10-24 are GitHub's bulk import; 1,713 repos renamed or transferred in the window (only 29 flip back), which is why Silver keys on `repo.id`.
6. **Live data:** see section 2 (OpenDigger vs GH Archive measurement).

## Progress log

**Tue Dec 8 (Claude):**

- **Code written:** `infra/01_gcp_setup.sh`, `pipeline/00`, `00b`, `01`, `02`, and `tests/`. The local end-to-end test covers the landing manifest, 404 hours, multi-member gzip, rename via id, name-only match, dedupe, malformed lines, bots, control events, and the prefilter giving the same results as no prefilter.
- **Bug found by the test:** Spark's `from_json` returns *partial rows* for truncated lines. Now caught with `_corrupt_record` and counted as `parse_failures`.
- **npm history fetched** (pinned to npm-high-impact 1.13.0): 17,333 of 17,338 packages, 3.46M releases, 9,997 repos, 47.2% single-maintainer.
- **Cluster scripts drafted:** `infra/02` image, `03` cluster, `04` landing Job, `05` Spark job and `99` teardown.

**Wed Dec 9 (Morgan + Claude):**

- `00b`: 9,831 of 9,997 repos resolved to a stable `repo_id` (677 renamed/moved, 166 not found).
- Cloud Build and GKE nodes run as the Compute Engine default service account, which new projects give no roles: **`infra/01b`** grants them (bucket-scoped storage). README section on service accounts and the two errors.
- Landed 2015–2019 (Jobs in parallel), Silver one year at a time, Gold, then tore down GKE.
- **Bug found while writing Gold:** a later Silver run could overwrite an earlier run's month (events created 23:59 Dec 31 sit in the Jan 1 00h file). Fixed with `events_spill/`; checked that no December had been overwritten (every run's first event is Jan 1 of its own year). Regression test added.
- **`pipeline/03_gold.py`** + `tests/test_gold_local.py` (known-answer scenario, plus a negative test for missing hours).
- `sql/bigquery/04_advisories.sql` → `data/advisories.csv` (3,954 rows).
- **`sql/duckdb/03_platinum_repo_risk.sql`** (five signals, evidence text) and **`04_backtest.sql`** (raw and activity-matched lift, case study, ranked list).
- **`eda/03_opendigger_coverage.py`**: measured OpenDigger vs GH Archive (section 2).

## 4. Plan for the last two days

The order follows the dependencies: live layer and labels in parallel → Atlas → MCP demo → story.

### Thu Dec 10: live layer, AI step, serve
1. **Live layer (Claude builds, Morgan runs):** `pipeline/06_live_poll.py` (OpenDigger hour → target-repo JSON lines) and `pipeline/07_live_stream.py` (Structured Streaming → alerts). Local test with fixtures first. In Cloud Shell: install pyspark *(needs your OK)*, run the 24-hour replay, then a short live run.
2. **In parallel, Morgan: hand labels.** Claude draws the sample from Silver `issue_text` (labels: security report, "is this maintained?", new-maintainer request, other). Aim for 200; 100 is the floor.
3. **Claude labeling:** Haiku, batched, prompt committed to `skills/`. API key stays in `.env` and Morgan runs it. Agreement vs hand labels → `fact_text_label`.
4. **Atlas M0** *(needs your OK: cloud resource, free tier)*: one document per repo (latest score, signals, evidence, history summary) + a `live_alerts` collection. Ask it twice: one repo-month score in MQL vs DuckDB SQL.
5. **MongoDB MCP server** with Claude Desktop; dry-run the demo questions.

### Fri Dec 11: story and submit
6. Commit `skills/` and the labeling prompt. Rewrite the README (built architecture, how to run, query index, findings, data sources incl. OpenDigger).
7. Final deck in story order: problem → solution → sources → architecture → layers/model → analysis → **conclusions** → live demo. Reuse check-in slides 2, 5–13 and update 3, 4 and 14. Spot-check the 10 Gold repos on GitHub for slide 6.
8. Record by mid-afternoon (about 10 min, ending with a repo walkthrough) so there is buffer time.
9. Secret scan, zip (no data), submit repo link + zip + MP4. **Tear down:** stop the live poller, pause Atlas, confirm nothing is billing except the bucket (delete it with `infra/99 --everything` after grading).

Smaller open items from slide 14: explain the 2026 advisory spike (MAL reports, `bigquery/03 C2`), and dormant repos (Gold's dense `fact_repo_month` now separates silence from renames).

## 5. If time runs short, cut in this order

1. Atlas Search (the live layer covers "search or streaming")
2. A dashboard beyond static charts
3. Hand labels, cut to 100
4. The live run, keeping only the 24-hour replay
5. The live GitHub signals, keeping only the npm publisher check on new releases

**Do not cut:** Atlas + MCP demo, the backtest finding, the live layer replay, the recording.
