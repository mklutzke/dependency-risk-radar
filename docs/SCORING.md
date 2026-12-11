# How the risk score works, and what it does and doesn't show

Written Dec 9, 2026. Code: `sql/duckdb/03_platinum_repo_risk.sql` (score), `sql/duckdb/04_backtest.sql` (backtest), `eda/04_score_sensitivity.py` (sensitivity). Numbers are from the 2015–2019 Gold run.

## In short

- The score detects **a change in who controls a repo**, and the evidence for it. It does not detect vulnerabilities, and it cannot tell a malicious handoff from a friendly one.
- **The five signals were designed with event-stream in mind**, so event-stream scoring the maximum is a sanity check, not validation.
- What *is* informative: the full pattern is rare and the result doesn't depend on fine-tuned numbers. Event-stream stays in the top 0.4% of repos under every variant tested.
- At the maximum score, the list finds **56 complete handoffs in 2016–2019 (about one a month among ~7,000 repos). One of them, event-stream, turned out to be malicious.** The other two in its own month have no advisories and look like ordinary maintainer handovers.

## 1. What the score is for

**Threat model.** A dependency becomes dangerous when someone new gains control of it: they get write access, become the main committer and publish to npm. Event-stream (2018) and xz Utils (2024) both started this way. The score asks one question per repo and month: *did control of this repo just change hands?*

**Out of scope:**

- **Ordinary vulnerabilities.** Bugs in code that hasn't changed hands look like any other activity (section 6).
- **Stolen credentials.** If an attacker publishes from the real maintainer's account, nothing changes in GitHub activity or in who the npm publisher is. eslint-scope (Jul 2018) was this kind of incident, and many of the widely reported npm incidents since then have been account compromises rather than handoffs.
- **Intent.** A new maintainer taking over is usually good news for a project. The score shows *that* it happened; a person decides whether it matters.

## 2. Inputs

One row per repo × month from Gold `fact_repo_month`, plus `fact_package_release` for npm. "Control event" means a push, a merged PR (credited to the merger), a member added, a release published or a tag created. Bots are excluded: `[bot]` logins and known pre-2019 bot accounts such as greenkeeper.

## 3. The five signals

A signal is checked once per month. It only counts for **established** repos: at least 12 months since the repo's first event *and* at least 12 months into the loaded window (Jan 2015). Before that, "new" can't be told apart from "first seen in our data".

| Signal | Fires when | Weight | Why |
|---|---|---|---|
| **handoff** | a new controller appears after **≥ 6 months with no control events at all** (or a repo with 12+ months of history and none ever) | 3 | The dormant-then-new-owner pattern. Highest weight because an abandoned project being picked up by a stranger is the core of the threat model |
| **new_ctrl** | a new controller does **≥ 50%** of the month's control events (and there are ≥ 3) | 2 | A new contributor sending a PR is normal; a newcomer suddenly doing most of the control is not |
| **top_pusher** | the month's top pusher (≥ 3 pushes, ≥ 50%) is **not** the top pusher of the previous 12 months | 2 | Who actually lands the code changed |
| **publisher** | an npm version of the repo's packages is published by **someone who has never published that package before** | 2 | Control of the artifact users install changed. This is the one signal fully visible in 2026 data |
| **member** | someone is **given write access** (MemberEvent added) | 1 | Necessary for a handoff, but happens routinely in active projects, so it gets the lowest weight |

"New controller" means the account's first control event on that repo **within the loaded history** (2015 onward), not ever.

**Score** = the weighted sum of signals that fired in the **trailing 3 months** (m-2 … m), from 0 to 10. A 3-month window lets steps that happen weeks apart add up, as they do in a real handoff. `abandoned` (no control for ≥ 24 months) is reported separately and isn't part of the score.

## 4. How it was designed, and the circularity

Both the signals and the weights come from the proposal's case study: event-stream's maintainer had gone quiet, right9ctrl was given access, took over the commits and published a new version. **The score is close to a formal description of that story**, so event-stream matching it says little about whether the score works.

Two things limit the damage:

- **The parameters were set before seeing the real data and not tuned after.** The SQL was written and tested on synthetic data, then run once on Gold. Every number in this document comes from that first run. This version of the score is frozen as **v1**; any later change gets a dated entry here with the reason.
- The questions that *can* be tested are whether the result depends on the exact numbers (section 5), and what else the score finds (section 6).

What can't be tested in this window is whether the pattern predicts **malicious** takeovers in general. Event-stream is the only handoff-type takeover of a high-impact npm package in 2015–2019 (n = 1).

## 5. Sensitivity: does event-stream only win under these exact numbers?

`eda/04_score_sensitivity.py` re-scores every repo-month under 17 variants. For each one, it shows event-stream's best score before disclosure (Sep–Oct 2018) and how many of the 6,050 established repos scored at least as high that month.

| Variant | event-stream | Repos ≥ it | Share |
|---|---|---|---|
| **chosen weights (3,2,2,2,1)** | 10 / 10 | 3 | 0.05% |
| equal weights | 5 / 5 | 3 | 0.05% |
| drop handoff | 7 / 7 | 14 | 0.23% |
| drop new_ctrl | 8 / 8 | 3 | 0.05% |
| drop top_pusher | 8 / 8 | 6 | 0.10% |
| drop publisher | 8 / 8 | 4 | 0.07% |
| drop member | 9 / 9 | 9 | 0.15% |
| GitHub signals only | 4 / 4 | 4 | 0.07% |
| **npm publisher only** | 1 / 1 | **183** | **3.0%** |
| handoff gap 3 months | 10 / 10 | 10 | 0.17% |
| **handoff gap 12 months** | **7 / 10** | **23** | **0.38%** |
| new-controller share 0.3 / 0.7 | 10 / 10 | 3 | 0.05% |
| top-pusher share 0.3 / 0.7 | 10 / 10 | 3 | 0.05% |
| established after 6 / 24 months | 10 / 10 | 3 | 0.05% / 0.06% |

What this shows:

- **The weights hardly matter at the top.** Event-stream fires all five signals, so any positive weighting gives it the maximum. Equal weights give the same 3 repos. The real design choice is *which* signals are used, not their weights.
- **No single signal carries it.** Dropping any one leaves event-stream in the top 0.25%. Dropping handoff costs the most.
- **One threshold sits close to the case.** Event-stream went 11 months without control events. A 12-month handoff gap would have missed the handoff signal, and it would drop to 7/10 (top 0.38%). The 6-month threshold had margin, but this is the parameter to be careful about.
- **The npm signal alone is weak.** A first-time publisher fires for 3% of repos in any given month. It only becomes rare in combination with GitHub signals, which matters for the live layer, where npm is the strongest signal still available.

## 6. What the score finds besides event-stream

**At the maximum (10):** 56 repos reached it in 2016–2019, in 140 repo-months, out of 6,929 established repos. **Two of the 56 had an advisory within the next 12 months:**

- **event-stream:** the malicious release, disclosed two months later.
- **markedjs/marked:** new maintainers took over in Dec 2017, then ordinary XSS and ReDoS bugs were reported (Jan and Jul 2018). A project that changes hands often gets its old bugs found and disclosed. That's a side effect of the handoff, not an attack.

The other 54 have no advisory in the following year; four more have advisories, but only years later (2025–2026). In September 2018, event-stream shared the top with two other repos:

| Repo | What happened (from the evidence text) |
|---|---|
| dominictarr/event-stream | right9ctrl: handoff after 11 months, 92% of control, 100% of pushes, published 3.3.5, write access |
| rtfeldman/seamless-immutable | crudh: handoff after 7 months, 91% of control, 100% of pushes, published 7.1.4, write access |
| thekemkid/hdr-histogram-percentiles-obj | mcollina: handoff after 6 months, 89% of control, 100% of pushes, published 2.0.0, write access |

All three are the same pattern. Neither of the other two has any advisory in the data, and mcollina is a long-standing Node.js maintainer. **Activity data alone can't tell them apart**, so a person reading the evidence has to.

**Against GHSA advisories (2016-07 to 2020-01, 192 testable):** the raw lift looks good, at 1.7× at threshold 3. But repos with advisories are much busier than average (a median of 24.5 control events in 6 months, against 3), and busy repos fire more signals. Compared within activity tiers, the lift is about 1 (0.89 for the busiest tier, 1.28 for the middle one), so **the score has no predictive value for ordinary vulnerabilities.** That's consistent with section 1.

**Review-list size:** about 13 repos a month score ≥ 8 and about 3 score 10, out of ~5,200 established. That's small enough for a person to read the evidence every month.

## 7. Known blind spots

- **Credential theft** is invisible (eslint-scope).
- **History starts in 2015**, so the first year can't be scored and "new" means new since 2015.
- **Gold ends in 2019.** The live layer can't use the history-based signals (handoff, new_ctrl, top_pusher) for 2026 without a backfill.
- **Merges are invisible after Oct 2025.** GitHub strips PR payloads (measured in `eda/03`), so merged PRs no longer count as control events in any event archive.
- **Pusher ≠ author.** Control is credited to whoever pushed or merged, which suits the threat model, but it misattributes work landed by a maintainer on someone else's behalf.
- **Monorepo moves** break the package → repo link for history. npm now links eslint-scope to eslint/js, so its Gold history is espree's.
- **The bot list** is a regex and will miss some plain-account bots, inflating new_ctrl or top_pusher for repos that switched bots.

## 8. What would actually validate it

1. **Label the 56 maximum-score episodes by hand** (benign handover, unclear, malicious) from the repo's issues and README around that month. This gives the precision of the claim the score actually makes ("control changed hands"), and the base rate of malicious cases among handoffs.
2. **Out-of-sample incidents after 2019.** Run the same score on post-2019 data (OpenDigger since Sep 2026, npm history to date) against takeovers that weren't used in the design.
3. **Compare against simple baselines,** such as "npm publisher changed" alone (3% of repos a month), to show what the GitHub signals add.

## 9. How to describe it on the slides

- Good: *"The score flags a change of control. In 2016–2019 it found 56 complete handoffs among 7,000 repos. Event-stream was one of them, two months before disclosure; the others look like ordinary handovers."*
- Good: *"It was designed from the event-stream case, so event-stream scoring 10 is a sanity check. What holds up: no single number or signal drives it (top 0.4% under every variant)."*
- Good: *"It does not predict ordinary vulnerabilities (lift ≈ 1 after matching on activity)."*
- Avoid: *"The score predicts supply-chain attacks"* (n = 1) and *"it caught event-stream"* without the circularity caveat.

## Reproduce

```bash
mkdir -p data/platinum
duckdb data/drr.duckdb < sql/duckdb/03_platinum_repo_risk.sql   # score -> data/platinum/repo_risk.parquet
duckdb data/drr.duckdb < sql/duckdb/04_backtest.sql             # backtest, case study, ranked list
python eda/04_score_sensitivity.py                               # section 5 -> data/score_sensitivity.csv
```

## Change log

- **v1, Dec 9, 2026:** first version. Five signals, weights 3/2/2/2/1, trailing 3 months, established after 12 months. Run once on Gold; not tuned.
- **Live layer, Dec 11, 2026** (`pipeline/07`; the batch score is unchanged): the first 24-hour replay raised 3 "new npm publisher" alerts, and all 3 were `GitHub Actions`. That's npm **trusted publishing**: a project starting to publish from CI instead of a person's account. Switching to it is an improvement, not a handoff, and it couldn't occur in 2015–2019. A first-time CI publisher is now an info-level `publisher_to_ci` alert. Write-access alerts where the actor is the new member (GitHub's record of an *accepted* invitation) now say "accepted".
