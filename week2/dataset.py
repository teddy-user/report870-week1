"""Export the frozen week 1 dataset in the two input formats."""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from kiem_thu_tuan_1 import generate, batch, stream

ROWS = generate(1000)
EXPECTED = {"#".join(k): list(v) for k, v in batch(ROWS).items()}
assert batch(ROWS) == stream(ROWS) and len(EXPECTED) == 6 and len(ROWS) == 2300


def json_lines():
    return "".join(json.dumps(dict(order_id=i, ver=v, order_day=d, category=c, order_status=s,
                                    cents=p, items=q, event_utc=f"{d}T{i%24:02d}:{i%60:02d}:{v:02d}Z"),
                              separators=(",", ":"))+"\n" for i,v,d,c,s,p,q in ROWS).encode()


def inputs(experiment, run, base):
    # order_id is the unique event key in Orders. oid is the business order ID.
    for j, (i,v,d,c,s,p,q) in enumerate(ROWS):
        yield dict(order_id=base+j, experiment=experiment, run=run, oid=i, ver=v, day=d,
                   category=c, status=s, cents=p, items=q)


if __name__ == "__main__":
    print(json.dumps(EXPECTED, indent=2, sort_keys=True))
    print("bytes", len(json_lines()))
