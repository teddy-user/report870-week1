"""Compare only warm runs. Verify every run against the independent SQL result."""
import json
from pathlib import Path
from dataset import fixture


def audit(data):
    if not __debug__:
        raise RuntimeError("Use normal Python mode so that all assertions run")
    assert data["orders"] == 10000 and data["region"] == "us-east-1"
    rows, expected = fixture(data["orders"])
    runs = data["runs"]
    assert [r["strategy"] for r in runs] == ["baseline", "baseline", "reuse_tx"]
    assert [r["phase"] for r in runs] == ["warmup", "before", "after"]
    assert len(rows) == data["events"] == 23000
    for run in runs:
        usage = run["usage"]
        assert run["groups"] == expected and run["final_match"]
        assert usage["records"] == len(rows) and usage["calls"] > 0
        assert run["observed_ms"] >= run["ingest_ms"] > 0
        assert 0 <= usage["stale"] <= usage["conflicts"]
        assert 0 <= usage["reused"] <= usage["conflicts"]
        if run["strategy"] == "baseline":
            assert usage["reused"] == 0
        # Each completed chunk has one initial read; retries may reuse the tx.
        assert usage["batch_gets"] + usage["reused"] == usage["chunks"] + usage["conflicts"]
        print(run["phase"], "6/6", run["observed_ms"], "ms", usage["errors"], "error lines",
              usage["conflicts"], "retries", usage["reused"], "reused", usage["reads"], "read units")
    before, after = runs[1:]
    for key in ("observed_ms", "ingest_ms", "reads", "batch_gets", "billed_ms", "conflicts"):
        a, b = [r[key] if key in r else r["usage"][key] for r in (before, after)]
        print(key, a, "->", b, f"{(b/a-1)*100:+.2f}%" if a else "n/a")


def export(state):
    # Explicit allowlist. Keep identifiers and private resource names out of Git.
    public = dict(orders=state["order_count"], region="us-east-1", events=23000, runs=[])
    fields = ("strategy", "begin", "input_wru", "ingest_ms", "observed_ms", "first_batch_log_ms",
              "last_batch_log_ms", "probe_rru", "groups", "final_match")
    counters = ("calls", "chunks", "records", "errors", "conflicts", "stale", "batch_gets",
                "reused", "reads", "writes", "billed_ms")
    for phase, row in zip(("warmup", "before", "after"), state["runs"], strict=True):
        run = {k: row[k] for k in fields}
        run.update(phase=phase, usage={k: row["usage"][k] for k in counters})
        public["runs"].append(run)
    audit(public)
    return public


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--state", type=Path, help="Export a private measured trial")
    parser.add_argument("--out", type=Path, help="New JSON file, must not exist")
    args = parser.parse_args()
    if args.state and args.out:
        result = export(json.loads(args.state.read_text()))
        with args.out.open("x", encoding="utf-8", newline="\n") as out:
            print(json.dumps(result, indent=2, sort_keys=True), file=out)
    elif args.state or args.out:
        parser.error("Use both --state and --out")
    else:
        audit(json.loads(Path(__file__).with_name("measurements_retry.json").read_text()))
