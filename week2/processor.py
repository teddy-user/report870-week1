"""DynamoDB Streams consumer for immutable, uniquely numbered order events."""
import json
import os
import random
import time
from collections import defaultdict
import boto3
from boto3.dynamodb.types import TypeSerializer, TypeDeserializer

db = boto3.client("dynamodb")
table = os.environ["METRICS"]
dump = TypeSerializer().serialize
load = TypeDeserializer().deserialize


def encode(obj):
    return {k: dump(v) for k, v in obj.items()}


def decode(item):
    return {k: load(v) for k, v in item.items()}


def contribution(row):
    paid = int(row["status"] == "PAID")
    return [paid, int(row["status"] == "CANCELLED"), paid * row["cents"], paid * row["items"]]


def prepare(run, events, usage):
    # Day and category are immutable. Duplicate versions have identical content.
    newest = {}
    for e in events:
        oid = str(e["oid"])
        if oid not in newest or e["ver"] > newest[oid]["ver"]:
            newest[oid] = e
    keys = [encode(dict(pk=run + "#state", sk=oid)) for oid in newest]
    usage["batch_gets"] += 1
    res = db.batch_get_item(RequestItems={table: {"Keys": keys, "ConsistentRead": True}},
                            ReturnConsumedCapacity="TOTAL")
    usage["reads"] += sum(x["CapacityUnits"] for x in res["ConsumedCapacity"])
    if res.get("UnprocessedKeys"):
        raise RuntimeError("Incomplete state read; retry the batch")
    before = {x["sk"]: x for x in map(decode, res["Responses"][table])}
    delta = defaultdict(lambda: [0, 0, 0, 0])
    tx = []
    for oid, e in newest.items():
        old = before.get(oid)
        if old and e["ver"] <= old["ver"]:
            continue
        vector = contribution(e)
        previous = old["vector"] if old else (0, 0, 0, 0)
        key = e["day"] + "#" + e["category"]
        delta[key] = [t + a - b for t, a, b in zip(delta[key], vector, previous)]
        put = dict(TableName=table, Item=encode(dict(pk=run+"#state", sk=oid, ver=e["ver"], vector=vector)),
                   ConditionExpression="attribute_not_exists(pk)")
        if old:
            put.update(ConditionExpression="ver = :v", ExpressionAttributeValues=encode({":v": old["ver"]}))
        tx.append({"Put": put})
    for key, vec in delta.items():
        tx.append({"Update": dict(TableName=table, Key=encode(dict(pk=run, sk=key)),
                                  UpdateExpression="ADD paid :p, cancelled :c, revenue_cents :r, sold :s",
                                  ExpressionAttributeValues=encode(dict(zip((":p",":c",":r",":s"),vec))))})
    # At most 80 distinct order states and 6 aggregate items, committed together.
    return tx


def apply(run, events, strategy):
    usage = dict(reads=0, conflicts=0, batch_gets=0, reused=0, stale=0)
    tx = None
    for attempt in range(15):
        if tx is None:
            tx = prepare(run, events, usage)
        else:
            usage["reused"] += 1
        try:
            write = db.transact_write_items(TransactItems=tx, ReturnConsumedCapacity="TOTAL") if tx else {}
            units = sum(v["CapacityUnits"] for v in write.get("ConsumedCapacity", []))
            print("REPORT870", json.dumps(dict(run=run, strategy=strategy, records=len(events),
                                               writes=units, **usage)))
            return
        except db.exceptions.TransactionCanceledException as exc:
            codes = {r.get("Code") for r in exc.response.get("CancellationReasons", [])}
            codes.discard("None")
            if attempt == 14 or not codes or codes - {
                    "ConditionalCheckFailed", "TransactionConflict",
                    "ThrottlingError", "ProvisionedThroughputExceeded"}:
                raise
            usage["conflicts"] += 1
            if "ConditionalCheckFailed" in codes:
                usage["stale"] += 1
            # Reuse only after a pure conflict. All state writes still check the
            # expected version atomically with ADD. A stale version forces a rebuild.
            if strategy != "reuse_tx" or codes != {"TransactionConflict"}:
                tx = None
            time.sleep(random.uniform(0.08, min(1.2, 0.25 * 2**attempt)))


def handler(event, context):
    groups = defaultdict(list)
    for record in event["Records"]:
        image = record["dynamodb"].get("NewImage", {})
        if record["eventName"] != "INSERT" or image.get("experiment", {}).get("S") != os.environ["EXPERIMENT"]:
            continue
        item = decode(image)
        strategy = item.get("strategy", "baseline")
        if strategy not in ("baseline", "reuse_tx"):
            raise ValueError("Unknown retry strategy")
        groups[item["run"], strategy].append(item)
    for (run, strategy), rows in groups.items():
        for i in range(0, len(rows), 80):
            apply(run, rows[i:i+80], strategy)
    return {"runs": len(groups)}
