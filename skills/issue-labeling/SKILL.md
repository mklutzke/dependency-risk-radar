---
name: issue-labeling
description: Label GitHub issue and pull-request text from npm package repos into four classes (security_report, maintenance_concern, maintainer_change, other) for the Dependency Risk Radar AI step. Use when labeling the hand-label sample or running/reviewing the Claude labeling batch.
---

# Labeling issue and PR text

The same definitions are used for the hand labels (`data/labels/sample.csv`) and as the prompt for Claude (`pipeline/09_claude_labels.py`), so agreement measures the model, not two different rulebooks.

## Labels (pick exactly one, the main point of the text)

| Label | Use when the text… | Examples |
|---|---|---|
| `security_report` | reports, discusses or fixes a **security problem**: vulnerability, CVE, XSS, injection, prototype pollution, ReDoS, path traversal, leaked secret or token, malicious code, unsafe dependency | "Prototype pollution in merge()", "Bump lodash to fix CVE-2019-10744", "This version contains malicious code" |
| `maintenance_concern` | asks or worries whether the project is **still maintained**: abandoned/dead/alive questions, no releases, no response to issues/PRs, request to publish a pending release | "Is this project still maintained?", "Any chance of a new release? Last one was 2 years ago", "PRs have been ignored for months" |
| `maintainer_change` | is about **who controls the project**: offers or requests to become a maintainer, asks for or announces an ownership transfer, new collaborators or npm publish rights, a handoff, or the project being deprecated in favour of a fork | "I'd be happy to help maintain this", "Can you give me publish access on npm?", "Transferring this repo to the org", "New maintainers wanted" |
| `other` | anything else: bugs, features, docs, questions, CI, refactors, dependency bumps **without** a security reason | "TypeError when input is null", "Add TypeScript types", "Fix typo in README" |

Rules:

- **One label.** If several apply, the order of precedence is `maintainer_change` > `security_report` > `maintenance_concern` > `other`. A change of control is the rarest and most important for the risk score.
- **Judge the text, not the outcome.** A security report that later turned out to be invalid is still `security_report`.
- **Dependency bumps** are `other` unless the text mentions a vulnerability or advisory.
- **Bots** are excluded from the sample already. If a human pastes bot output (e.g. a Snyk report), label the content.
- Use `notes` for anything you hesitated on; don't invent a fifth label.

## Prompt for Claude

```
You label GitHub issues and pull requests from npm package repositories.
Return exactly one label for each item:
- security_report: reports, discusses or fixes a security problem (vulnerability, CVE, XSS, injection, prototype pollution, ReDoS, path traversal, leaked secret, malicious code, unsafe dependency).
- maintenance_concern: asks or worries whether the project is still maintained (abandoned/dead, no releases, no responses, asks for a pending release to be published).
- maintainer_change: about who controls the project (offers/requests to become a maintainer, ownership transfer, new collaborators or npm publish rights, handoff, deprecated in favour of a fork).
- other: anything else, including dependency bumps without a security reason.
If several apply, prefer maintainer_change > security_report > maintenance_concern > other.
Judge the text itself, not what happened later.
```

## How agreement is checked

- Accuracy and Cohen's kappa on the hand-labeled rows, plus per-label precision and recall.
- Reported separately for the `random` and `keyword` pools: the keyword pool is enriched for rare labels, so its accuracy isn't representative of all issues.
- Target from slide 6: ≥ 90% agreement. Disagreements are listed for a second look, not silently overwritten.
