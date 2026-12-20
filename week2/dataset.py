"""Export the week 1 order stream in two formats, with a per-run event namespace."""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from kiem_thu_tuan_1 import generate, batch, stream

SIZES = (1000, 10000)
RUN_STRIDE = 100_000
MAX_RUNS = 8


def fixture(size):
    if size not in SIZES:
        raise ValueError(f"Supported order counts: {SIZES}")
    rows = generate(size)
    reference = batch(rows)
    assert len(reference) == 6 and reference == stream(rows)
    assert len(rows) == size * 23 // 10 and len(rows) < RUN_STRIDE
    return rows, {"#".join(k): list(v) for k, v in reference.items()}


def event_base(start_ms, index):
    # Non-overlapping intervals, even for trials started one millisecond apart.
    if start_ms <= 0 or not 1 <= index <= MAX_RUNS:
        raise ValueError("Invalid trial timestamp or run number")
    return -(start_ms * 10 + index) * RUN_STRIDE


# Keep the 19 December offline audit reproducible without CLI flags.
ROWS, EXPECTED = fixture(1000)


def json_lines(rows=ROWS):
    return "".join(json.dumps(dict(order_id=i, ver=v, order_day=d, category=c, order_status=s,
                                    cents=p, items=q, event_utc=f"{d}T{i%24:02d}:{i%60:02d}:{v:02d}Z"),
                              separators=(",", ":"))+"\n" for i,v,d,c,s,p,q in rows).encode()


def inputs(experiment, run, base, rows=ROWS):
    # order_id is the unique event key in Orders. oid is the business order ID.
    for j, (i,v,d,c,s,p,q) in enumerate(rows):
        yield dict(order_id=base+j, experiment=experiment, run=run, oid=i, ver=v, day=d,
                   category=c, status=s, cents=p, items=q)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--orders", type=int, choices=SIZES, default=1000)
    rows, expected = fixture(parser.parse_args().orders)
    print(json.dumps(expected, indent=2, sort_keys=True))
    print("records", len(rows), "bytes", len(json_lines(rows)))
