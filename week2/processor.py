"""DynamoDB Streams consumer for immutable, uniquely numbered order events."""
import json
import os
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


def apply(run, events):
    # Day and category are immutable. Duplicate versions have identical content.
    newest = {}
    for e in events:
        oid = str(e["oid"])
        if oid not in newest or e["ver"] > newest[oid]["ver"]:
            newest[oid] = e
    keys = [encode(dict(pk=run + "#state", sk=oid)) for oid in newest]
    res = db.batch_get_item(RequestItems={table: {"Keys": keys, "ConsistentRead": True}},
                            ReturnConsumedCapacity="TOTAL")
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
    write = db.transact_write_items(TransactItems=tx, ReturnConsumedCapacity="TOTAL") if tx else {}
    units = lambda r: sum(v["CapacityUnits"] for v in r.get("ConsumedCapacity", []))
    print("REPORT870", json.dumps(dict(run=run, records=len(events), reads=units(res), writes=units(write))))


def handler(event, context):
    groups = defaultdict(list)
    for record in event["Records"]:
        image = record["dynamodb"].get("NewImage", {})
        if record["eventName"] != "INSERT" or image.get("experiment", {}).get("S") != os.environ["EXPERIMENT"]:
            continue
        item = decode(image)
        groups[item["run"]].append(item)
    for run, rows in groups.items():
        for i in range(0, len(rows), 80):
            apply(run, rows[i:i+80])
    return {"runs": len(groups)}
