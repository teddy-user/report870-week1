"""Sanitize private trial data and reproduce the alternating load experiment offline."""
import argparse
import json
import sys
from datetime import datetime, timedelta
from functools import lru_cache
from pathlib import Path
from statistics import median

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "week2"))
from dataset import fixture, json_lines
from audit_paired import estimate

LOADS = [1000, 10000, 1000, 10000]


@lru_cache(maxsize=2)
def reference(size):
    rows, expected = fixture(size)
    return len(rows), len(json_lines(rows)), expected


def pick(src, fields):
    return {k: src[k] for k in fields.split()}


def sanitize(state):
    if not __debug__:
        raise RuntimeError("Assertions required")
    assert state["name"] == "report870-w3-" + str(state["start"] // 1000)
    warm = state["runs"][0]
    assert state["order_count"] == 1000 and warm["final_match"]
    assert warm["usage"]["records"] == 2300
    result = dict(region="us-east-1", warmup_ms=warm["observed_ms"], pairs=[])
    for i, (pair, batch, stream) in enumerate(zip(state["pairs"], state["batches"],
                                              state["runs"][1:], strict=True), 2):
        assert pair["index"] == i and pair["scheduled"] and "excluded" not in batch
        assert batch["label"] == "pair" + str(i)
        assert stream["run"] == state["name"] + "-" + str(i)
        assert stream["orders"] == pair["orders"]
        s = pick(stream, "strategy input_wru probe_rru ingest_ms observed_ms groups final_match")
        s["usage"] = pick(stream["usage"], "records reads writes calls billed_ms errors conflicts")
        a = pick(batch, "upload_ms total_ms engine_ms scanned submit end observed_ms groups")
        result["pairs"].append(dict(**pick(pair, "index orders target wait_ms"),
                                   begin=stream["begin"], batch=a, stream=s))
    verify(result)
    return result


def verify(data):
    if not __debug__:
        raise RuntimeError("Run without -O")
    assert data["region"] == "us-east-1" and data["warmup_ms"] > 0
    assert [p["orders"] for p in data["pairs"]] == LOADS
    rows = []
    last_end = None
    for i, pair in enumerate(data["pairs"], 2):
        assert pair["index"] == i
        n = pair["orders"]
        count, length, expected = reference(n)
        a, s = pair["batch"], pair["stream"]
        start, target, submit, finish = map(datetime.fromisoformat,
            [pair["begin"], pair["target"], a["submit"], a["end"]])
        assert all(t.tzinfo is not None for t in (start, target, submit, finish))
        assert start < target <= submit <= finish
        assert last_end is None or start >= last_end
        assert abs((target-start).total_seconds()*1000 - pair["wait_ms"]) <= 1
        assert 18000 <= pair["wait_ms"] <= 21000
        assert 0 < a["upload_ms"] < pair["wait_ms"] < a["observed_ms"]
        assert 0 < a["engine_ms"] <= a["total_ms"] < a["observed_ms"]
        assert abs((finish-submit).total_seconds()*1000 - a["total_ms"]) <= 2
        assert a["scanned"] == length
        assert 0 < s["ingest_ms"] <= s["observed_ms"]
        assert a["groups"] == s["groups"] == expected and s["final_match"]
        assert s["strategy"] == "reuse_tx" and s["input_wru"] >= count
        usage = s["usage"]
        assert usage["records"] == count and usage["errors"] == 0
        assert min(usage[k] for k in ["calls", "billed_ms", "reads", "writes"]) > 0
        assert usage["conflicts"] >= 0 and s["probe_rru"] > 0
        batch, stream, probes = estimate(pair)
        elapsed = max(a["observed_ms"],s["observed_ms"])
        last_end = start + timedelta(milliseconds=elapsed)
        rows.append(dict(orders=n, batch_ms=a["observed_ms"], stream_ms=s["observed_ms"],
            batch_usd=sum(batch.values()), stream_usd=sum(stream.values()), probe_usd=probes,
            elapsed_ms=elapsed, dynamodb=stream["orders"]+stream["metrics_reads"]+stream["metrics_writes"],
            lambda_usd=stream["requests"]+stream["compute"]))
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--state", type=Path)
    ap.add_argument("--out", type=Path)
    args = ap.parse_args()
    if args.state or args.out:
        if not args.state or not args.out or HERE.parent in args.state.resolve().parents:
            ap.error("Specify --state outside the repository and --out together")
        data = sanitize(json.loads(args.state.read_text()))
        with args.out.open("x", encoding="utf8", newline="\n") as f:
            print(json.dumps(data, indent=2, sort_keys=True), file=f)
    else:
        data = json.loads((HERE/"pairs.json").read_text())
    rows = verify(data)
    for r in rows:
        print(r["orders"], "6/6", r["batch_ms"], r["stream_ms"],
              f'{r["batch_usd"]:.8f}', f'{r["stream_usd"]:.8f}')
    for n in sorted(set(LOADS)):
        group = [r for r in rows if r["orders"] == n]
        print(n, "medians", {k: float(median(r[k] for r in group))
             for k in ("batch_ms", "stream_ms", "batch_usd", "stream_usd", "dynamodb", "lambda_usd")})
    print("Observed wall ms, paired runs only", sum(r["elapsed_ms"] for r in rows))


if __name__ == "__main__":
    main()
