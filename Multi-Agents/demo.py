"""Submit a goal through the API, poll until done, print the pipeline trace."""
import json
import sys
import time

import requests

API = "http://localhost:8000"
goal = " ".join(sys.argv[1:]) or "Write a function that checks if a string is a palindrome."

task_id = requests.post(f"{API}/tasks", json={"goal": goal}).json()["task_id"]
print(f"task {task_id} submitted: {goal}")

while True:
    t = requests.get(f"{API}/tasks/{task_id}").json()
    if t["status"] in ("done", "failed"):
        break
    time.sleep(1)

print("\n=== HISTORY ===")
for h in t["history"]:
    print(f"- {h['agent']:8s} {h.get('duration_s', '?')}s  {'ERROR: ' + h['error'] if 'error' in h else 'ok'}")
p = t["payload"]
print(f"\nstatus: {t['status']}   tests passed: {p.get('passed')}")
print("\n=== PLAN ===\n" + json.dumps(p.get("plan"), indent=2))
print("\n=== CODE ===\n" + p.get("code", ""))
print("\n=== TEST REPORT ===\n" + p.get("test_report", {}).get("output", p.get("error", "")))
with open(f"run_{task_id[:8]}.json", "w") as f:
    json.dump(t, f, indent=2)
print(f"\nfull trace saved to run_{task_id[:8]}.json")