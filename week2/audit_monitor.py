"""Audit the saved trial without AWS calls. Run after installing boto3."""
from datetime import datetime
import json
from pathlib import Path
from monitor import reconcile
from dataset import fixture


def check(data):
    if not __debug__:
        raise RuntimeError("Assertions must be enabled")
    assert data["region"] == "us-east-1" and data["orders"] == 1000
    rows, expected = fixture(data["orders"])
    assert data["logs"]["records"] == len(rows) and len(expected) == 6
    start = datetime.fromisoformat(data["start_utc"])
    end = datetime.fromisoformat(data["end_exclusive_utc"])
    assert start < end
    for metric, points in data["metrics"].items():
        times = [datetime.fromisoformat(point["utc"]) for point in points]
        assert times == sorted(set(times))
        assert all(start <= t < end and t.second == t.microsecond == 0 for t in times)
        assert all(p["Sum"] >= 0 for p in points)
        if metric == "Duration":
            assert all(p["SampleCount"] > 0 and 0 <= p["Maximum"] <= p["Sum"] for p in points)
    report = reconcile(data)
    print("CloudWatch vs Lambda logs", report)
    print("Alarm at collection", data["alarm"], "transitions", data["transitions"])
    return report


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("snapshot", nargs="?", type=Path,
                        default=Path(__file__).with_name("measurements_monitor.json"))
    args = parser.parse_args()
    result = check(json.loads(args.snapshot.read_text()))
    if not result["healthy"]:
        raise SystemExit("Incomplete or unhealthy trial: review the raw measurements")
