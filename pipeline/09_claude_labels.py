"""
Pipeline 09 - AI step: Claude labels issue/PR text, checked against hand labels.

  label   send data/labels/claude.csv to Claude Haiku in batches of 20, using the
          prompt in skills/issue-labeling/SKILL.md (the same definitions the hand
          labels use). Results are cached per item, so a rerun only sends what's
          missing. -> data/labels/claude_labels.jsonl, fact_text_label.csv
  check   compare with Morgan's labels in data/labels/sample.csv: accuracy,
          Cohen's kappa, per-label precision/recall, split by pool (random vs
          keyword). -> agreement.json, disagreements.csv (printed too)

Run on the laptop, from the repo root (stdlib only; the key is read from .env
or the environment and never printed or written anywhere):
  python pipeline/09_claude_labels.py label
  python pipeline/09_claude_labels.py check

Cost: ~2,000 items x ~500 tokens in, a few tokens out each -> well under $1 on Haiku.
"""
import argparse
import csv
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LABELS = ["security_report", "maintenance_concern", "maintainer_change", "other"]
MODEL = "claude-haiku-5-5"
API = "https://api.anthropic.com"
BATCH = 20
TEXT_MAX = 1500


def env_key():
    if os.environ.get("ANTHROPIC_API_KEY"):
        return os.environ["ANTHROPIC_API_KEY"]
    env = ROOT / ".env"
    if env.exists():
        for line in env.read_text(encoding="utf-8").splitlines():
            if line.strip().startswith("ANTHROPIC_API_KEY="):
                return line.split("=", 1)[1].strip().strip('"').strip("'")
    raise SystemExit("ANTHROPIC_API_KEY not found in the environment or .env")


def skill_prompt():
    s = (ROOT / "skills/issue-labeling/SKILL.md").read_text(encoding="utf-8")
    m = re.search(r"## Prompt for Claude\s+```\s*\n(.*?)```", s, re.S)
    if not m:
        raise SystemExit("prompt block not found in skills/issue-labeling/SKILL.md")
    return m.group(1).strip()


def read_csv(path):
    with open(path, newline="", encoding="utf-8-sig") as fh:
        return list(csv.DictReader(fh))


def call(api, key, model, system, items, retries=4):
    """One request labelling a batch. Returns {sample_id: label}."""
    body = "\n\n".join(
        f"<item id=\"{it['sample_id']}\">\n<title>{it['title']}</title>\n"
        f"<body>{(it['body_excerpt'] or '')[:TEXT_MAX]}</body>\n</item>" for it in items)
    user = (f"{body}\n\nReturn only JSON, no prose: "
            '{"labels": [{"id": "<item id>", "label": "<one of ' + "|".join(LABELS) + '>"}]} '
            "with one entry per item, in any order.")
    # no `temperature`: the API rejects it for this model ("deprecated"); the task is a fixed label set anyway
    payload = json.dumps({"model": model, "max_tokens": 40 * len(items) + 100,
                          "system": system, "messages": [{"role": "user", "content": user}]}).encode()
    for attempt in range(retries):
        req = urllib.request.Request(f"{api}/v1/messages", data=payload, method="POST", headers={
            "x-api-key": key, "anthropic-version": "2023-06-01", "content-type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=120) as r:
                out = json.loads(r.read())
            text = "".join(b.get("text", "") for b in out.get("content", []) if b.get("type") == "text")
            j = json.loads(text[text.index("{"): text.rindex("}") + 1])
            got = {str(x["id"]): x["label"] for x in j["labels"] if x.get("label") in LABELS}
            if all(str(it["sample_id"]) in got for it in items):
                return got, out.get("usage", {})
            raise ValueError(f"{len(items) - len(got)} items missing or invalid")
        except urllib.error.HTTPError as err:
            if err.code in (429, 500, 502, 503, 529) and attempt < retries - 1:
                time.sleep(5 * (attempt + 1))
                continue
            raise SystemExit(f"API error {err.code}: {err.read()[:300]!r}")   # body never contains the key
        except (ValueError, KeyError) as err:
            if attempt == retries - 1:
                raise SystemExit(f"could not parse the model's answer after {retries} tries: {err}")
            time.sleep(2)


def cmd_label(args):
    lab = Path(args.dir)
    items = read_csv(lab / "claude.csv")
    cache_path = lab / "claude_labels.jsonl"
    done = {}
    if cache_path.exists():
        for line in cache_path.read_text(encoding="utf-8").splitlines():
            r = json.loads(line)
            if r["model"] == args.model:
                done[str(r["sample_id"])] = r
    todo = [it for it in items if str(it["sample_id"]) not in done]
    system = skill_prompt()
    key = env_key()
    print(f"{len(items):,} items, {len(done):,} cached, {len(todo):,} to label with {args.model}", flush=True)
    batches = [todo[i:i + BATCH] for i in range(0, len(todo), BATCH)]
    usage = Counter()
    with open(cache_path, "a", encoding="utf-8") as cache, ThreadPoolExecutor(max_workers=args.workers) as pool:
        for n, (got, u) in enumerate(pool.map(lambda b: call(args.api, key, args.model, system, b), batches), 1):
            now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            for sid, label in got.items():
                rec = {"sample_id": int(sid), "label": label, "model": args.model, "labeled_at": now}
                cache.write(json.dumps(rec) + "\n")
                done[sid] = rec
            cache.flush()
            usage.update({k: v for k, v in u.items() if isinstance(v, int)})
            if n % 10 == 0 or n == len(batches):
                print(f"  {n}/{len(batches)} batches", flush=True)
    by_id = {str(it["sample_id"]): it for it in items}
    with open(lab / "fact_text_label.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["event_id", "sample_id", "pool", "repo_name", "url", "label", "model_version", "labeled_at"])
        for sid, r in sorted(done.items(), key=lambda kv: int(kv[0])):
            it = by_id.get(sid)
            if it:
                w.writerow([it["event_id"], sid, it["pool"], it["repo_name"], it["url"], r["label"],
                            r["model"], r["labeled_at"]])
    dist = Counter(r["label"] for r in done.values())
    print(f"labels: {dict(dist)}; tokens: {dict(usage)}")
    print(f"wrote {lab / 'fact_text_label.csv'}")


def kappa(pairs):
    n = len(pairs)
    po = sum(a == b for a, b in pairs) / n
    ca, cb = Counter(a for a, _ in pairs), Counter(b for _, b in pairs)
    pe = sum(ca[l] * cb[l] for l in LABELS) / (n * n)
    return round((po - pe) / (1 - pe), 3) if pe < 1 else 1.0


def metrics(pairs):
    if not pairs:
        return None
    per = {}
    for l in LABELS:
        tp = sum(h == l and c == l for h, c in pairs)
        fp = sum(h != l and c == l for h, c in pairs)
        fn = sum(h == l and c != l for h, c in pairs)
        per[l] = {"hand": tp + fn, "claude": tp + fp,
                  "precision": round(tp / (tp + fp), 3) if tp + fp else None,
                  "recall": round(tp / (tp + fn), 3) if tp + fn else None}
    return {"n": len(pairs), "accuracy": round(sum(h == c for h, c in pairs) / len(pairs), 3),
            "kappa": kappa(pairs), "per_label": per}


def cmd_check(args):
    lab = Path(args.dir)
    hand = [r for r in read_csv(lab / args.hand) if (r.get("label") or "").strip()]   # blank label = excluded
    bad = [r for r in hand if r["label"].strip() not in LABELS]
    if bad:
        raise SystemExit(f"{len(bad)} hand labels aren't one of {LABELS}, e.g. sample_id "
                         f"{bad[0]['sample_id']}: {bad[0]['label']!r}")
    claude = {}
    for line in (lab / "claude_labels.jsonl").read_text(encoding="utf-8").splitlines():
        r = json.loads(line)
        claude[str(r["sample_id"])] = r["label"]
    rows = [(r, r["label"].strip(), claude[str(r["sample_id"])]) for r in hand if str(r["sample_id"]) in claude]
    if not rows:
        raise SystemExit("no overlap between hand labels and Claude labels yet")
    pairs = [(h, c) for _, h, c in rows]
    rep = {"overall": metrics(pairs),
           "by_pool": {p: metrics([(h, c) for r, h, c in rows if r["pool"] == p]) for p in ("random", "keyword")},
           "confusion_hand_x_claude": {h: {c: sum(1 for hh, cc in pairs if hh == h and cc == c) for c in LABELS}
                                       for h in LABELS},
           "target_accuracy": 0.9}
    (lab / "agreement.json").write_text(json.dumps(rep, indent=2))
    with open(lab / "disagreements.csv", "w", newline="", encoding="utf-8-sig") as fh:
        w = csv.writer(fh)
        w.writerow(["sample_id", "pool", "url", "title", "hand", "claude", "notes"])
        for r, h, c in rows:
            if h != c:
                w.writerow([r["sample_id"], r["pool"], r["url"], r["title"], h, c, r.get("notes", "")])
    o = rep["overall"]
    base = max(Counter(h for h, _ in pairs).values()) / len(pairs)
    rep["majority_class_accuracy"] = round(base, 3)
    (lab / "agreement.json").write_text(json.dumps(rep, indent=2))
    print(f"hand-labeled rows compared: {o['n']}  accuracy {o['accuracy']}  kappa {o['kappa']}  (target >= 0.9)")
    print(f"  always guessing the most common hand label would score {base:.3f}: read kappa and recall, not accuracy")
    for p, m in rep["by_pool"].items():
        if m:
            print(f"  {p:<8} n={m['n']:<4} accuracy {m['accuracy']}  kappa {m['kappa']}")
    print(f"  {'label':<20} {'hand':>5} {'claude':>6} {'prec':>6} {'recall':>6}")
    for l, m in o["per_label"].items():
        print(f"  {l:<20} {m['hand']:>5} {m['claude']:>6} {str(m['precision']):>6} {str(m['recall']):>6}")
    print(f"wrote {lab / 'agreement.json'} and {lab / 'disagreements.csv'} "
          f"({sum(h != c for h, c in pairs)} disagreements)")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["label", "check"])
    ap.add_argument("--dir", default=str(ROOT / "data/labels"))
    ap.add_argument("--model", default=MODEL)
    ap.add_argument("--api", default=API, help="API base URL (a local stub in tests)")
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--hand", default="sample.csv", help="hand-labeled file in --dir (check)")
    args = ap.parse_args()
    {"label": cmd_label, "check": cmd_check}[args.cmd](args)


if __name__ == "__main__":
    main()
