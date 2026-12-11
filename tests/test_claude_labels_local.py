"""
Local test of pipeline/09 against a stub of the Messages API (no network, no
real key: ANTHROPIC_API_KEY is set to a dummy for the subprocess).

  python tests/test_claude_labels_local.py

Checks: the prompt comes from the skill file, batching (45 items -> 3 requests),
a malformed first answer is retried, the cache makes a rerun send nothing, and
`check` computes accuracy / kappa / per-label numbers on the hand-labeled rows.
"""
import csv
import json
import os
import shutil
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TMP = Path("/tmp/drr_labels_test")
SEEN = {"requests": 0, "systems": set()}


def rule(text):
    t = text.lower()
    if "maintain this" in t or "transfer" in t:
        return "maintainer_change"
    if "cve" in t or "xss" in t:
        return "security_report"
    if "still maintained" in t:
        return "maintenance_concern"
    return "other"


class Stub(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["content-length"])))
        SEEN["requests"] += 1
        SEEN["systems"].add(body["system"][:40])
        assert self.headers["x-api-key"] == "dummy-test-key"
        if SEEN["requests"] == 1:   # first answer is garbage: must be retried
            text = "Sure! Here are the labels: (not json)"
        else:
            import re
            items = re.findall(r'<item id="(\d+)">\n<title>(.*?)</title>\n<body>(.*?)</body>',
                               body["messages"][0]["content"], re.S)
            text = json.dumps({"labels": [{"id": i, "label": rule(t + " " + b)} for i, t, b in items]})
        out = json.dumps({"content": [{"type": "text", "text": text}],
                          "usage": {"input_tokens": 100, "output_tokens": 10}}).encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)


def main():
    shutil.rmtree(TMP, ignore_errors=True)
    TMP.mkdir()
    texts = (["Is this still maintained?", "XSS in render()", "I'd like to help maintain this",
              "TypeError on null", "Docs typo"] * 9)
    cols = ["sample_id", "event_id", "pool", "repo_name", "kind", "created_at", "url", "title", "body_excerpt"]
    with open(TMP / "claude.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=cols)
        w.writeheader()
        for i, t in enumerate(texts):
            w.writerow({"sample_id": i + 1, "event_id": 100 + i, "pool": "random" if i % 5 < 3 else "keyword",
                        "repo_name": "o/r", "kind": "issue", "created_at": "2018-09-01",
                        "url": f"https://github.com/o/r/issues/{i}", "title": t, "body_excerpt": ""})
    # hand labels for the first 10; #4 deliberately disagrees (hand says security_report)
    hand = {1: "maintenance_concern", 2: "security_report", 3: "maintainer_change", 4: "security_report",
            5: "other", 6: "maintenance_concern", 7: "security_report", 8: "maintainer_change", 9: "other",
            10: "other"}
    with open(TMP / "sample.csv", "w", newline="", encoding="utf-8-sig") as fh:
        w = csv.DictWriter(fh, fieldnames=["sample_id", "event_id", "pool", "repo_name", "url", "title",
                                           "body_excerpt", "label", "notes"], extrasaction="ignore")
        w.writeheader()
        for i, t in enumerate(texts[:12]):
            w.writerow({"sample_id": i + 1, "event_id": 100 + i, "pool": "random" if i % 5 < 3 else "keyword",
                        "repo_name": "o/r", "url": "u", "title": t, "body_excerpt": "",
                        "label": hand.get(i + 1, ""), "notes": ""})

    srv = HTTPServer(("127.0.0.1", 0), Stub)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    api = f"http://127.0.0.1:{srv.server_port}"
    env = {**os.environ, "ANTHROPIC_API_KEY": "dummy-test-key"}
    cmd = [sys.executable, str(ROOT / "pipeline/09_claude_labels.py")]
    r = subprocess.run(cmd + ["label", "--dir", str(TMP), "--api", api, "--workers", "1"],
                       capture_output=True, text=True, env=env)
    print(r.stdout, r.stderr[-2000:])
    assert r.returncode == 0
    assert SEEN["requests"] == 4, SEEN          # 3 batches of 20/20/5 + 1 retry
    assert len(SEEN["systems"]) == 1 and next(iter(SEEN["systems"])).startswith("You label GitHub issues")
    assert "dummy-test-key" not in r.stdout + r.stderr
    rows = list(csv.DictReader(open(TMP / "fact_text_label.csv")))
    assert len(rows) == 45 and {x["label"] for x in rows} == {"maintenance_concern", "security_report",
                                                               "maintainer_change", "other"}
    r2 = subprocess.run(cmd + ["label", "--dir", str(TMP), "--api", api], capture_output=True, text=True, env=env)
    assert "0 to label" in r2.stdout and SEEN["requests"] == 4, r2.stdout   # cache: nothing resent

    r3 = subprocess.run(cmd + ["check", "--dir", str(TMP)], capture_output=True, text=True, env=env)
    print(r3.stdout, r3.stderr[-2000:])
    a = json.loads((TMP / "agreement.json").read_text())
    assert a["overall"]["n"] == 10 and a["overall"]["accuracy"] == 0.9, a["overall"]
    assert a["confusion_hand_x_claude"]["security_report"]["other"] == 1
    assert a["overall"]["per_label"]["security_report"]["recall"] == round(2 / 3, 3)
    assert 0.8 < a["overall"]["kappa"] < 0.9, a["overall"]["kappa"]
    dis = list(csv.DictReader(open(TMP / "disagreements.csv", encoding="utf-8-sig")))
    assert [d["sample_id"] for d in dis] == ["4"]
    srv.shutdown()
    print("\nALL LOCAL LABELING TESTS PASSED")


if __name__ == "__main__":
    main()
