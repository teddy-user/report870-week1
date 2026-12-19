"""Offline audit of the exported measurements. No SDK or AWS access required."""
from datetime import datetime
from pathlib import Path
from statistics import median
import json
from dataset import EXPECTED, json_lines, ROWS

data = json.loads(Path(__file__).with_name("measurements.json").read_text())
assert len(json_lines()) == data["input_bytes"] == 351757
assert len(data["athena"]) == 4 and len(data["stream"]) == 8
for q in data["athena"]:
    assert q["groups"] == EXPECTED and q["scanned"] == len(json_lines())
    print("Athena", q["label"], q["total_ms"], "ms, 6/6")
    if q["label"] == "schedule":
        target = datetime.fromisoformat(data["schedule_utc"])
        print("Scheduled completion, s:", (datetime.fromisoformat(q["end"])-target).total_seconds())
for i,r in enumerate(data["stream"],1):
    matched = r.get("groups") == EXPECTED
    assert matched == r["final_match"] == (i>2)
    print("Stream",i,"OK" if matched else "timeout",r["usage"]["records"],"records")
    if matched:
        assert r["usage"]["records"] == len(ROWS)
# Indicative rates in USD, before free tier, for the measured components.
# https://aws.amazon.com/{athena,dynamodb,lambda}/pricing/
last = data["stream"][-3:]
estimates = []
for r in last:
    u = r["usage"]
    assert u["errors"]==0
    ddb = ((r["input_wru"]+u["writes"])*.625 + (r["probe_rru"]+u["reads"])*.125)/1e6
    function = u["calls"]*.20/1e6 + u["billed_ms"]*.001*.25*.0000166667
    estimates.append(ddb+function)
    print(f"DynamoDB + Lambda: {ddb:.8f} + {function:.8f} = {ddb+function:.8f} USD")
print("Median event time (ms):",median(r["observed_ms"] for r in last))
print("Median measured components (USD):",round(median(estimates),8))
print("Athena scan minimum, approximate USD:",5*10/1_000_000)
print("All assertions passed. The offline check validates the snapshot; it does not contact AWS.")
