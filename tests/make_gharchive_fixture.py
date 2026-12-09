"""
Synthetic GH Archive hours for testing pipeline/01 and /02 without the network.

Same line format as data.gharchive.org (2015+): compact JSON, keys in the order
id, type, actor, repo, payload, public, created_at, org. The edge cases are the
traps from EDA 1 (slide 9) plus file-level ones:

  - target repo matched by id, and the same id under an OLD name (rename)
  - target matched by name only (no id in the targets file yet)
  - non-target repos (most lines), incl. PRs whose payload has a nested head.repo
  - control events: push, merged PR (merged_by != actor), member added,
    release published, tag created (and a branch create that is NOT control)
  - bots: dependabot[bot] and a pre-2019 plain-account bot (greenkeeperio-bot)
  - the same event id in two different hours (dedupe)
  - one malformed (truncated) line on a target repo
  - one hour stored as a multi-member gzip
  - one hour missing entirely (404)

Writes <out>/src/*.json.gz, <out>/target_repos.csv and <out>/expected.json.
"""
import gzip
import json
import random
import sys
from pathlib import Path

out = Path(sys.argv[1] if len(sys.argv) > 1 else "/tmp/drr_fixture")
src = out / "src"
src.mkdir(parents=True, exist_ok=True)
rng = random.Random(42)

DAY = "2018-09-04"
HOURS = [5, 6, 7]          # 8 is requested but missing (404)
T_ID, T_OLD, T_NEW = 1001, "dominictarr/event-stream-old", "dominictarr/event-stream"
N_ID, N_NAME = 2002, "Some-Org/Name-Only"   # target by name; mixed case on purpose
OTHER = [(9000 + i, f"noise/repo{i}") for i in range(50)]

next_id = [8_000_000_000]


def eid():
    next_id[0] += 1
    return str(next_id[0])


def ev(type_, actor, repo, payload, ts, id_=None):
    a_id, a_login = actor
    r_id, r_name = repo
    return json.dumps({
        "id": id_ or eid(), "type": type_,
        "actor": {"id": a_id, "login": a_login, "display_login": a_login, "gravatar_id": "",
                  "url": f"https://api.github.com/users/{a_login}", "avatar_url": ""},
        "repo": {"id": r_id, "name": r_name, "url": f"https://api.github.com/repos/{r_name}"},
        "payload": payload, "public": True, "created_at": ts,
        "org": {"id": 1, "login": r_name.split("/")[0]},
    }, separators=(",", ":"))


DOM, RIGHT, BOT, GK, ALICE = (1, "dominictarr"), (2, "right9ctrl"), (3, "dependabot[bot]"), \
    (4, "greenkeeperio-bot"), (5, "alice")
exp = {"silver_events": 0, "control_events": 0, "bot_events": 0, "issue_text_rows": 0,
       "types": {}, "parse_failures": 0, "duplicates_removed": 0, "lines": 0,
       "missing_hours": [f"{DAY}-8"], "repos_matched_by_name_only": 1}


def count(type_, control=False, bot=False, text=False):
    exp["silver_events"] += 1
    exp["types"][type_] = exp["types"].get(type_, 0) + 1
    exp["control_events"] += control
    exp["bot_events"] += bot
    exp["issue_text_rows"] += text


dup_line = None
for h in HOURS:
    ts = f"{DAY}T{h:02d}:07:00Z"
    lines = []
    # noise: 200 events on non-target repos, some with nested repo objects in payload
    for _ in range(200):
        r = rng.choice(OTHER)
        if rng.random() < 0.3:
            lines.append(ev("PullRequestEvent", ALICE, r, {"action": "opened", "number": 1, "pull_request": {
                "number": 1, "merged": False, "user": {"id": 5, "login": "alice"}, "title": "x", "body": "y",
                "head": {"repo": {"id": T_ID, "name": T_NEW}}}}, ts))
        else:
            lines.append(ev("WatchEvent", ALICE, r, {"action": "started"}, ts))
    # target by id, under the current and the old name
    lines.append(ev("PushEvent", RIGHT, (T_ID, T_NEW), {"ref": "refs/heads/master", "size": 2, "distinct_size": 2}, ts))
    count("PushEvent", control=True)
    lines.append(ev("PushEvent", DOM, (T_ID, T_OLD), {"ref": "refs/heads/master", "size": 1, "distinct_size": 1}, ts))
    count("PushEvent", control=True)
    lines.append(ev("IssueCommentEvent", BOT, (T_ID, T_NEW), {"action": "created", "issue": {
        "number": 7, "user": {"id": 5, "login": "alice"}, "title": "t", "body": "b"}}, ts))
    count("IssueCommentEvent", bot=True)
    lines.append(ev("CreateEvent", RIGHT, (T_ID, T_NEW), {"ref": "feature", "ref_type": "branch"}, ts))
    count("CreateEvent")
    # target by name only (different case than the targets file)
    lines.append(ev("IssuesEvent", ALICE, (N_ID, N_NAME), {"action": "opened", "issue": {
        "number": 3, "user": {"id": 5, "login": "alice"}, "title": "Is this still maintained?",
        "body": "No release in two years. " * 500}}, ts))
    count("IssuesEvent", text=True)
    lines.append(ev("PushEvent", GK, (N_ID, N_NAME), {"ref": "refs/heads/greenkeeper/x", "size": 1, "distinct_size": 1}, ts))
    count("PushEvent", control=True, bot=True)
    if h == 5:
        lines.append(ev("MemberEvent", DOM, (T_ID, T_NEW), {"action": "added", "member": {"id": 2, "login": "right9ctrl"}}, ts))
        count("MemberEvent", control=True)
        dup_line = ev("WatchEvent", ALICE, (T_ID, T_NEW), {"action": "started"}, ts, id_="7999999999")
        lines.append(dup_line)
        count("WatchEvent")
        lines.append('{"id":"7999999998","type":"PushEvent","actor":{"id":2,"login":"right9ctrl"},'
                     f'"repo":{{"id":{T_ID},"name":"{T_NEW}"}},"payload":{{"ref":')  # truncated
        exp["parse_failures"] += 1
    if h == 6:
        lines.append(dup_line)  # same event id again, one hour later
        exp["duplicates_removed"] += 1
        lines.append(ev("PullRequestEvent", ALICE, (T_ID, T_NEW), {"action": "closed", "number": 9, "pull_request": {
            "number": 9, "merged": True, "user": {"id": 5, "login": "alice"},
            "merged_by": {"id": 2, "login": "right9ctrl"}, "title": "Add flatmap-stream", "body": ""}}, ts))
        count("PullRequestEvent", control=True)
        lines.append(ev("PullRequestEvent", ALICE, (T_ID, T_NEW), {"action": "opened", "number": 10, "pull_request": {
            "number": 10, "merged": False, "user": {"id": 5, "login": "alice"}, "title": "Docs", "body": "fix"}}, ts))
        count("PullRequestEvent", text=True)
    if h == 7:
        lines.append(ev("ReleaseEvent", RIGHT, (T_ID, T_NEW), {"action": "published", "release": {
            "tag_name": "v3.3.6", "prerelease": False}}, ts))
        count("ReleaseEvent", control=True)
        lines.append(ev("CreateEvent", RIGHT, (T_ID, T_NEW), {"ref": "v3.3.6", "ref_type": "tag"}, ts))
        count("CreateEvent", control=True)
    rng.shuffle(lines)
    data = ("\n".join(lines) + "\n").encode()
    exp["lines"] += len(lines)
    path = src / f"{DAY}-{h}.json.gz"
    if h == 6:  # two concatenated gzip members, like some real archive files
        half = len(lines) // 2
        a = ("\n".join(lines[:half]) + "\n").encode()
        b = ("\n".join(lines[half:]) + "\n").encode()
        path.write_bytes(gzip.compress(a) + gzip.compress(b))
    else:
        path.write_bytes(gzip.compress(data))

(out / "target_repos.csv").write_text(
    "repo_id,repo_name,source\n"
    f"{T_ID},{T_NEW},github_api\n"
    f",{N_NAME.lower()},npm_only\n")
(out / "expected.json").write_text(json.dumps(exp, indent=2))
print(json.dumps(exp, indent=2))
