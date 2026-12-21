"""Week 2 lab driver. Run with an isolated state file outside the repository."""
import argparse
import concurrent.futures as futures
import io
import json
import time
import zipfile
from datetime import datetime, timezone, timedelta
from pathlib import Path
import boto3
from boto3.dynamodb.types import TypeSerializer, TypeDeserializer
from botocore.exceptions import ClientError
from dataset import ROOT, SIZES, MAX_RUNS, fixture, event_base, inputs, json_lines

parser = argparse.ArgumentParser()
parser.add_argument("action", choices=["setup","batch","schedule","poll","events","measure","cleanup"])
parser.add_argument("--state", type=Path, required=True)
parser.add_argument("--stack", default="Report870-Week1-24110052")
parser.add_argument("--orders", type=int, choices=SIZES, help="Set at setup, then read from state")
parser.add_argument("--strategy", choices=("baseline", "reuse_tx"), help="Retry strategy for events")
parser.add_argument("--wait-seconds", type=int, choices=range(30, 541), metavar="30..540",
                    help="Override the post-ingest timeout for a new stream mapping")
args = parser.parse_args()
if args.wait_seconds and args.action != "events":
    parser.error("--wait-seconds applies only to events")
if args.strategy and args.action != "events":
    parser.error("--strategy applies only to events")
if not __debug__:
    raise RuntimeError("Run without -O to retain safety and reconciliation checks")
if ROOT in args.state.resolve().parents:
    raise ValueError("Keep private state outside the repository")
session = boto3.Session(region_name="us-east-1")
cf, s3, ddb, ath, fn, sched, logs = [session.client(s) for s in
    ("cloudformation","s3","dynamodb","athena","lambda","scheduler","logs")]
stack = cf.describe_stacks(StackName=args.stack)["Stacks"][0]
out = {x["OutputKey"]:x["OutputValue"] for x in stack["Outputs"]}
assert out["Account"] == session.client("sts").get_caller_identity()["Account"]
assert stack["StackStatus"] in ("CREATE_COMPLETE","UPDATE_COMPLETE")
assert out["Region"] == "us-east-1" and out["RoleReference"].endswith("/LabRole")
orders, metrics = out["IngestTable"], out["ReportTable"]
bucket = out["RawPath"].split("/")[2]
if args.action == "setup":
    assert not args.state.exists()
    start = int(time.time()*1000)
    state = dict(name="report870-w2-"+str(start//1000), stack=stack["StackId"],
                 start=start, order_count=args.orders or 1000, batches=[], runs=[])
else:
    state = json.loads(args.state.read_text())
    assert state["stack"] == stack["StackId"] and not state.get("cleaned")
size = state.get("order_count", 1000)
if args.orders is not None and size != args.orders:
    raise ValueError("Order count differs from the saved experiment")
ROWS, EXPECTED = fixture(size)
name = state["name"]
key = "raw/orders/"+name+"/orders.jsonl"
output = out["QueryResults"]+name+"/"
sql = (ROOT/"bao_cao_athena.sql").read_text().replace(
    "FROM report870_24110052.raw_orders",
    "FROM report870_24110052.raw_orders WHERE \"$path\" = 's3://"+bucket+"/"+key+"'")
assert name in sql
dump, load = TypeSerializer().serialize, TypeDeserializer().deserialize


def save():
    temp = args.state.with_suffix(".tmp")
    temp.write_text(json.dumps(state, indent=2))
    # A concurrent read can briefly lock the destination on Windows.
    for attempt in range(6):
        try:
            temp.replace(args.state)
            return
        except PermissionError:
            if attempt == 5:
                raise
            time.sleep(0.05 * 2**attempt)


def setup():
    print(name, flush=True)
    save()
    table = ddb.describe_table(TableName=orders)["Table"]
    assert table["StreamSpecification"]["StreamViewType"] == "NEW_AND_OLD_IMAGES"
    assert not fn.list_event_source_mappings(EventSourceArn=table["LatestStreamArn"])["EventSourceMappings"]
    data = json_lines(ROWS)
    s3.put_object(Bucket=bucket, Key=key, Body=data, IfNoneMatch="*", ContentType="application/x-ndjson")
    state["bytes"] = len(data)
    save()
    assert s3.get_object(Bucket=bucket, Key=key)["Body"].read() == data
    print("S3 verified", len(data), flush=True)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        z.write(Path(__file__).with_name("processor.py"), "processor.py")
    fn.create_function(FunctionName=name, Role=out["RoleReference"], Runtime="python3.12",
                       Handler="processor.handler", Code={"ZipFile":buf.getvalue()},
                       MemorySize=256, Timeout=60, Tags={"Project":"BatchVsEventReports","Owner":"24110052"},
                       Environment={"Variables":{"METRICS":metrics,"EXPERIMENT":name}})
    state["function"] = True
    save()
    fn.get_waiter("function_active_v2").wait(FunctionName=name)
    print("Lambda active",flush=True)
    mapping = fn.create_event_source_mapping(FunctionName=name, EventSourceArn=table["LatestStreamArn"],
        StartingPosition="TRIM_HORIZON", BatchSize=80, MaximumRetryAttempts=3, MaximumRecordAgeInSeconds=600,
        FilterCriteria={"Filters":[{"Pattern":json.dumps({"dynamodb":{"NewImage":{"experiment":{"S":[name]}}}})}]})
    state["uuid"] = mapping["UUID"]
    save()
    for _ in range(60):
        status = fn.get_event_source_mapping(UUID=state["uuid"])["State"]
        if status=="Enabled":
            print("Mapping",status)
            return
        time.sleep(2)
    raise RuntimeError("Mapping not ready")


def query_args(label):
    return dict(QueryString="/* "+name+" "+label+" */\n"+sql,
                QueryExecutionContext={"Database":out["Database"]},
                ResultConfiguration={"OutputLocation":output}, WorkGroup="primary")


def finish_query(qid, label, start):
    for _ in range(100):
        q = ath.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
        status = q["Status"]
        if status["State"] in ("SUCCEEDED","FAILED","CANCELLED"):
            break
        time.sleep(.3)
    if status["State"]!="SUCCEEDED":
        print(status["State"],status.get("StateChangeReason","")[:180])
        raise RuntimeError("Athena did not succeed")
    stats = q["Statistics"]
    rows = ath.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
    cols = [[v["VarCharValue"] for v in row["Data"]] for row in rows[1:]]
    result = {d+"#"+c:list(map(int,vals[:4])) for d,c,*vals in cols}
    assert len(rows)==7 and result==EXPECTED
    assert stats["DataScannedInBytes"] == state["bytes"]
    report = dict(label=label, id=qid, scanned=stats["DataScannedInBytes"],
        engine_ms=stats["EngineExecutionTimeInMillis"], total_ms=stats["TotalExecutionTimeInMillis"],
        submit=status["SubmissionDateTime"].isoformat(),end=status["CompletionDateTime"].isoformat(),
        observed_ms=round(1000*(time.time()-start)), groups=result)
    state["batches"].append(report)
    save()
    print({k:v for k,v in report.items() if k!="groups"},"6/6",flush=True)


def batch():
    label = "manual-"+str(len(state["batches"])+1)
    start = time.time()
    qid = ath.start_query_execution(**query_args(label))["QueryExecutionId"]
    finish_query(qid,label,start)


def schedule():
    target = datetime.now(timezone.utc).replace(second=0,microsecond=0)+timedelta(minutes=2)
    state["target"] = target.isoformat()
    save()
    try:
        sched.create_schedule(Name=name, ScheduleExpression="at("+target.strftime("%Y-%m-%dT%H:%M:%S")+")",
            ScheduleExpressionTimezone="UTC", FlexibleTimeWindow={"Mode":"OFF"},
            Target={"Arn":"arn:aws:scheduler:::aws-sdk:athena:startQueryExecution",
                    "RoleArn":out["RoleReference"],"Input":json.dumps(query_args("schedule")),
                    "RetryPolicy":{"MaximumRetryAttempts":0,"MaximumEventAgeInSeconds":60}})
        state["scheduled"] = True
        print("Schedule created",target.isoformat())
    except ClientError as e:
        state["schedule_error"] = e.response["Error"]["Code"]
        print("Scheduler",state["schedule_error"],e.response["Error"]["Message"][:230])
    save()


def poll():
    ids = ath.list_query_executions(WorkGroup="primary",MaxResults=25)["QueryExecutionIds"]
    for q in ath.batch_get_query_execution(QueryExecutionIds=ids)["QueryExecutions"]:
        if q["Query"].startswith("/* "+name+" schedule */"):
            finish_query(q["QueryExecutionId"],"schedule",datetime.fromisoformat(state["target"]).timestamp())
            return
    print("No matching scheduled query yet")


def write_chunk(items):
    consumed = 0
    pending = {orders:items}
    for attempt in range(7):
        response = ddb.batch_write_item(RequestItems=pending, ReturnConsumedCapacity="TOTAL")
        consumed += sum(x["CapacityUnits"] for x in response["ConsumedCapacity"])
        pending = response.get("UnprocessedItems",{})
        if not pending:
            return consumed
        time.sleep(.1 * 2**attempt)
    raise RuntimeError("Unprocessed writes")


def read_totals(run):
    response = ddb.query(TableName=metrics, KeyConditionExpression="pk = :run",
                         ExpressionAttributeValues={":run":dump(run)}, ConsistentRead=True,
                         ReturnConsumedCapacity="TOTAL")
    result = {load(row["sk"]):[int(load(row[k])) for k in ("paid","cancelled","revenue_cents","sold")]
              for row in response["Items"]}
    return result, response["ConsumedCapacity"]["CapacityUnits"]


def events():
    assert fn.get_event_source_mapping(UUID=state["uuid"])["State"]=="Enabled"
    idx = len(state["runs"])+1
    assert idx <= MAX_RUNS
    run = name+"-"+str(idx)
    base = event_base(state["start"], idx)
    # Event IDs are negative and scoped to this experiment, not week 1 business IDs.
    rows = list(inputs(name,run,base,ROWS))
    strategy = args.strategy or "baseline"
    for row in rows:
        row["strategy"] = strategy
    requests = [{"PutRequest":{"Item":{k:dump(v) for k,v in row.items()}}} for row in rows]
    assert read_totals(run)[0]=={}
    test = dict(run=run, strategy=strategy, base=base, begin=datetime.now(timezone.utc).isoformat())
    state["runs"].append(test)
    save()
    start = time.monotonic()
    with futures.ThreadPoolExecutor(max_workers=8) as pool:
        test["input_wru"] = sum(pool.map(write_chunk,[requests[i:i+25] for i in range(0,len(rows),25)]))
    test["ingest_ms"] = round((time.monotonic()-start)*1000)
    save()
    print("Ingest",test,flush=True)
    reads = 0
    deadline = time.monotonic() + (args.wait_seconds or (300 if size == 10000 else 90))
    while time.monotonic() < deadline:
        actual, rru = read_totals(run)
        reads += rru
        if actual==EXPECTED:
            test.update(observed_ms=round((time.monotonic()-start)*1000),groups=actual,probe_rru=reads)
            save()
            print(run, "6/6",test["observed_ms"],"ms",flush=True)
            return
        time.sleep(.3)
    print(actual)
    test.update(timeout=True, probe_rru=reads, last_groups=actual)
    save()
    raise RuntimeError("Timed out waiting for 6 groups")


def measure():
    import re
    all_events = [e for page in logs.get_paginator("filter_log_events").paginate(
        logGroupName="/aws/lambda/"+name, startTime=state["start"]) for e in page["events"]]
    from invocations import by_run
    grouped = by_run(all_events)
    assert set(grouped) == {r["run"] for r in state["runs"]}
    for run in state["runs"]:
        start = int(datetime.fromisoformat(run["begin"]).timestamp()*1000)
        entries = grouped[run["run"]]
        messages = [e["message"] for e in entries]
        payloads = [json.loads(m.split("REPORT870 ",1)[1]) for m in messages if "REPORT870 " in m]
        assert all(p["run"] == run["run"] for p in payloads)
        assert all(p.get("strategy", "baseline") == run.get("strategy", "baseline") for p in payloads)
        # CloudWatch timestamps and the generator clock are different clocks.
        offsets = [e["timestamp"] - start for e in entries if "REPORT870 " in e["message"]]
        if offsets:
            run.update(first_batch_log_ms=min(offsets), last_batch_log_ms=max(offsets))
        billed = [int(m.group(1)) for msg in messages if (m:=re.search(r"Billed Duration: (\d+) ms",msg))]
        stats = {k:sum(p.get(k,0) for p in payloads) for k in ("records","reads","writes","conflicts","batch_gets","reused","stale")}
        stats.update(chunks=len(payloads),calls=len(billed),billed_ms=sum(billed),errors=sum("[ERROR]" in m for m in messages))
        run["usage"] = stats
        run["final_match"] = read_totals(run["run"])[0]==EXPECTED
        if "observed_ms" in run:
            assert run["final_match"] and stats["records"]==len(ROWS) and stats["calls"]>0
        print(run["run"],stats,run["final_match"])
    save()


def cleanup():
    # Only the resources and keys of the selected trial, never the week 1 stack.
    assert name == "report870-w2-"+str(state["start"]//1000)
    if state.get("scheduled"):
        try:
            schedule_info = sched.get_schedule(Name=name)
            assert name in schedule_info["Target"]["Input"]
            sched.delete_schedule(Name=name)
        except sched.exceptions.ResourceNotFoundException:
            pass
    if "uuid" in state:
        try:
            info = fn.get_event_source_mapping(UUID=state["uuid"])
            assert info["FunctionArn"].endswith(":"+name)
            if info["State"]!="Deleting":
                fn.delete_event_source_mapping(UUID=state["uuid"])
            for _ in range(60):
                time.sleep(2)
                fn.get_event_source_mapping(UUID=state["uuid"])
            raise RuntimeError("Mapping still present; retry cleanup")
        except fn.exceptions.ResourceNotFoundException:
            pass
    if state.get("function"):
        try:
            info = fn.get_function(FunctionName=name)
            assert info["Configuration"]["Environment"]["Variables"]["EXPERIMENT"]==name
            fn.delete_function(FunctionName=name)
        except fn.exceptions.ResourceNotFoundException:
            pass
    print("Triggers and function removed", flush=True)
    for idx, t in enumerate(state["runs"],1):
        expected_base = (event_base(state["start"], idx) if "order_count" in state
                         else -state["start"]*1000-idx*10000)
        assert t["run"] == name+"-"+str(idx) and t["base"] == expected_base
    def erase(chunk):
        table, keys = chunk
        pending = {table:[{"DeleteRequest":{"Key":k}} for k in keys]}
        for attempt in range(9):
            pending = ddb.batch_write_item(RequestItems=pending).get("UnprocessedItems",{})
            if not pending:
                return
            time.sleep(min(3,.1 * 2**attempt))
        raise RuntimeError("Deletion incomplete")
    def matching(table):
        cond, vals = ("experiment = :n",{":n":dump(name)}) if table==orders else (
            "begins_with(pk, :prefix)",{":prefix":dump(name+"-")})
        attrs = ["order_id"] if table==orders else ["pk","sk"]
        allowed = {v for r in state["runs"] for v in (r["run"],r["run"]+"#state")}
        found = []
        for page in ddb.get_paginator("scan").paginate(TableName=table,ConsistentRead=True,
                FilterExpression=cond, ExpressionAttributeValues=vals,ProjectionExpression=",".join(attrs)):
            for k in page["Items"]:
                if table==metrics and load(k["pk"]) not in allowed:
                    continue
                found.append(k)
        return found
    for table in (orders,metrics):
        keys = matching(table)
        with futures.ThreadPoolExecutor(max_workers=6) as pool:
            list(pool.map(erase,[(table,keys[j:j+25]) for j in range(0,len(keys),25)]))
        assert not matching(table)
        print("Deleted trial rows",len(keys), flush=True)
    if "bytes" in state:
        s3.delete_object(Bucket=bucket,Key=key)
    prefix = output.split("/",3)[3]
    assert prefix == "athena-results/"+name+"/"
    objects = s3.list_objects_v2(Bucket=bucket,Prefix=prefix).get("Contents",[])
    if objects:
        result = s3.delete_objects(Bucket=bucket,Delete={"Objects":[{"Key":o["Key"]} for o in objects]})
        assert not result.get("Errors")
    assert not s3.list_objects_v2(Bucket=bucket,Prefix=prefix)["KeyCount"]
    assert not s3.list_objects_v2(Bucket=bucket,Prefix=key)["KeyCount"]
    if state.get("function"):
        try:
            logs.delete_log_group(logGroupName="/aws/lambda/"+name)
        except logs.exceptions.ResourceNotFoundException:
            pass
    state["cleaned"] = True
    save()
    print("Trial cleaned")


if __name__ == "__main__":
    globals()[args.action]()
