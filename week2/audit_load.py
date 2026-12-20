"""Check the measured 10k trial against regenerated orders, with no AWS access."""
import json
from datetime import datetime
from pathlib import Path
from dataset import fixture, json_lines


def audit(data):
    if not __debug__:
        raise RuntimeError("Use normal Python mode so that all assertions run")
    assert data["orders"] == 10000
    rows, expected = fixture(data["orders"])
    assert data["events"] == len(rows) == 23000
    assert data["input_bytes"] == len(json_lines(rows))
    assert data["athena"] and data["stream"]
    for query in data["athena"]:
        assert query["scanned"] == data["input_bytes"]
        assert query["groups"] == expected
        start, end = map(datetime.fromisoformat, (query["submit"], query["end"]))
        assert abs((end-start).total_seconds()*1000 - query["total_ms"]) <= 2
        print(query["label"], query["scanned"], "bytes", query["total_ms"], "ms, 6/6")
    assert any(q["label"]=="schedule" for q in data["athena"])
    for run in data["stream"]:
        u = run["usage"]
        assert run["final_match"] and run["groups"] == expected
        assert u["records"] == len(rows) and u["calls"] > 0
        assert run["observed_ms"] >= run["ingest_ms"] > 0
        print("Stream", u["records"], "events", run["observed_ms"], "ms, 6/6")
    print("Totals (paid, cancelled, cents, items)", list(map(sum, zip(*expected.values()))))


if __name__ == "__main__":
    audit(json.loads(Path(__file__).with_name("measurements_10000.json").read_text()))
