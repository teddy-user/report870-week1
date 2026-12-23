"""Offline verification and list-price model for the paired experiment."""
from datetime import datetime
from decimal import Decimal as D
import json
from pathlib import Path
from statistics import median
from dataset import fixture, json_lines

# us-east-1, standard on-demand rates before free allowances. See README.
RATES = dict(athena_tb="5", s3_put="0.000005", schedule="0.000001",
             write="0.000000625", read="0.000000125",
             invocation="0.0000002", gb_second="0.0000166667")


def same_query(actual, intended):
    # Athena may drop the terminating SQL semicolon.
    return actual.strip().removesuffix(";") == intended.strip().removesuffix(";")


def estimate(pair):
    r = {k: D(v) for k, v in RATES.items()}
    stats = pair["stream"]
    log = stats["usage"]
    scanned = pair["batch"]["scanned"]
    billed_mb = max(10, (scanned + 2**20 - 1) // 2**20)
    batch = dict(athena=r["athena_tb"] * billed_mb / 1024**2,
                 upload=r["s3_put"], scheduler=r["schedule"])
    stream = dict(orders=D(str(stats["input_wru"])) * r["write"],
                  metrics_writes=D(str(log["writes"])) * r["write"],
                  metrics_reads=D(str(log["reads"])) * r["read"],
                  requests=log["calls"] * r["invocation"],
                  compute=log["billed_ms"] * D("0.25") * r["gb_second"] / 1000)
    # Generator probes are test overhead, shown separately.
    return batch, stream, D(str(stats["probe_rru"])) * r["read"]


def verify(data):
    if not __debug__:
        raise RuntimeError("Run without -O")
    assert data["region"] == "us-east-1" and data["orders"] == 1000
    rows, expected = fixture(data["orders"])
    assert len(data["pairs"]) == 3 and data["events"] == len(rows)
    starts = []
    report = []
    for i, pair in enumerate(data["pairs"], 1):
        a, s = pair["batch"], pair["stream"]
        start, target, submit, end = map(datetime.fromisoformat,
                                        (pair["begin"], pair["target"], a["submit"], a["end"]))
        assert start < target <= submit <= end
        assert abs((target - start).total_seconds() * 1000 - pair["wait_ms"]) <= 1
        assert 18000 <= pair["wait_ms"] <= 21000
        assert 0 < a["upload_ms"] < pair["wait_ms"] < a["observed_ms"]
        assert abs((end - submit).total_seconds() * 1000 - a["total_ms"]) <= 2
        assert a["scanned"] == len(json_lines(rows))
        assert s["observed_ms"] >= s["ingest_ms"] > 0
        assert a["groups"] == s["groups"] == expected and s["final_match"]
        assert s["usage"]["records"] == len(rows) and s["usage"]["calls"] > 0
        assert s["usage"]["errors"] == 0 and s["strategy"] == "reuse_tx"
        starts.append(start)
        batch, stream, probes = estimate(pair)
        row = (a["observed_ms"], s["observed_ms"], sum(batch.values()), sum(stream.values()), probes)
        report.append(row)
        print(i, *row)
    assert starts == sorted(set(starts))
    print("Median (batch ms, stream ms, batch USD, stream USD, probe USD)",
          *[median(column) for column in zip(*report)])
    return report


def export(state):
    if not __debug__:
        raise RuntimeError("Run without -O")
    assert state["order_count"] == 1000 and len(state["runs"]) in (4, 5)
    warm = state["runs"][0]
    assert warm["final_match"] and warm["usage"]["records"] == 2300
    data = dict(orders=1000, region="us-east-1", events=2300,
                warmup_ms=warm["observed_ms"], pairs=[])
    for idx, (pair, batch, stream) in enumerate(zip(
            state["pairs"], state["batches"], state["runs"][1:], strict=True), 2):
        assert pair["index"] == idx and pair["scheduled"]
        assert stream["run"] == state["name"] + "-" + str(idx)
        assert batch["label"] == f"pair{idx}"
        if "excluded" in batch:
            assert idx == 2 and batch["groups"] == stream["groups"] and stream["final_match"]
            data["excluded"] = dict(reason=batch["excluded"], stream_ms=stream["observed_ms"],
                                    athena_ms=batch["total_ms"], scanned=batch["scanned"])
            continue
        a = {k: batch[k] for k in ("scanned", "submit", "end", "total_ms", "engine_ms",
                                    "upload_ms", "observed_ms", "groups")}
        s = {k: stream[k] for k in ("input_wru", "probe_rru", "ingest_ms", "observed_ms",
                                     "strategy", "groups", "final_match")}
        s["usage"] = {k: stream["usage"][k] for k in
                      ("calls", "records", "billed_ms", "reads", "writes", "errors", "conflicts")}
        data["pairs"].append(dict(begin=stream["begin"], target=pair["target"],
                                  wait_ms=pair["wait_ms"], batch=a, stream=s))
    verify(data)
    return data


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--state", type=Path)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    if args.state and args.out:
        result = export(json.loads(args.state.read_text()))
        with args.out.open("x", encoding="utf-8", newline="\n") as f:
            print(json.dumps(result, indent=2, sort_keys=True), file=f)
    elif args.out or args.state:
        parser.error("Specify both --out and --state")
    else:
        verify(json.loads(Path(__file__).with_name("measurements_paired.json").read_text()))
