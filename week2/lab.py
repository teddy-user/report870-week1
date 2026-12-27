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
parser.add_argument("action", choices=["setup","batch","schedule","poll","events","paired","recover","measure","cleanup"])
parser.add_argument("--state", type=Path, required=True)
parser.add_argument("--stack", default="Report870-Week1-24110052")
parser.add_argument("--week3", action="store_true", help="Set up isolated mixed-size pairs")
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
    prefix = "report870-w3-" if args.week3 else "report870-w2-"
    state = dict(name=prefix+str(start//1000), stack=stack["StackId"],
                 start=start, order_count=args.orders or 1000, batches=[], runs=[])
else:
    state = json.loads(args.state.read_text())
    assert state["stack"] == stack["StackId"] and not state.get("cleaned")
mixed = state["name"] == "report870-w3-" + str(state["start"]//1000)
if args.week3 and args.action != "setup":
    parser.error("--week3 applies only to setup")
if mixed and args.action not in {"setup", "events", "paired", "measure", "cleanup"}:
    parser.error("Unsupported mixed trial action")
size = state.get("order_count", 1000)
if mixed and args.action == "paired":
    size = args.orders or size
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


def finish_query(qid, label, start, paired_run=False):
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
    assert stats["DataScannedInBytes"] == (len(json_lines(ROWS)) if mixed else state["bytes"])
    report = dict(label=label, id=qid, scanned=stats["DataScannedInBytes"],
        engine_ms=stats["EngineExecutionTimeInMillis"], total_ms=stats["TotalExecutionTimeInMillis"],
        submit=status["SubmissionDateTime"].isoformat(),end=status["CompletionDateTime"].isoformat(),
        groups=result)
    if paired_run:
        return report
    report["observed_ms"] = round(1000*(time.time()-start))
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
        sample, reference = fixture(run["orders"]) if mixed and "orders" in run else (ROWS, EXPECTED)
        run["final_match"] = read_totals(run["run"])[0] == reference
        if "observed_ms" in run:
            assert run["final_match"] and stats["records"]==len(sample) and stats["calls"]>0
        print(run["run"],stats,run["final_match"])
    save()


def pair_key(index):
    return key.replace("orders.jsonl", f"pair{index}.jsonl")


def paired_query(label, dest):
    params = query_args(label)
    assert params["QueryString"].count(key) == 1
    params["QueryString"] = params["QueryString"].replace(key, dest)
    return params


def find_query(params):
    from audit_paired import same_query
    ids = ath.list_query_executions(WorkGroup="primary", MaxResults=20)["QueryExecutionIds"]
    if ids:
        found = ath.batch_get_query_execution(QueryExecutionIds=ids)["QueryExecutions"]
        for q in found:
            if same_query(q["Query"], params["QueryString"]):
                return q["QueryExecutionId"]


def recover():
    # Preserve a successful query with a missed polling window. Never infer a
    # client observation time from the AWS server's completion timestamp.
    idx = len(state["runs"])
    assert idx == 2 and not state["batches"] and len(state["pairs"]) == 1
    assert state["pairs"][0]["index"] == idx and "observed_ms" in state["runs"][-1]
    label = f"pair{idx}"
    qid = find_query(paired_query(label, pair_key(idx)))
    assert qid
    report = finish_query(qid, label, None, paired_run=True)
    report["excluded"] = "missed_client_observation"
    state["batches"].append(report)
    save()
    print(label, "reconciled 6/6, excluded")


def paired():
    # One warm-up run, then one fresh S3 key, scheduler and event range per pair.
    idx = len(state["runs"]) + 1
    assert len(state["batches"]) == idx - 2
    if mixed:
        assert 2 <= idx <= 7 and size in SIZES
    else:
        assert size == 1000 and 2 <= idx <= 4 + sum("excluded" in x for x in state["batches"])
    assert all(r["strategy"] == "reuse_tx" and "observed_ms" in r for r in state["runs"])
    assert fn.get_event_source_mapping(UUID=state["uuid"])["State"] == "Enabled"
    pairs = state.setdefault("pairs", [])
    assert len(pairs) == idx - 2
    label = f"pair{idx}"
    target_name = name + "-" + label
    run = name + "-" + str(idx)
    base = event_base(state["start"], idx)
    rows = list(inputs(name, run, base, ROWS))
    requests = [{"PutRequest": {"Item": {k: dump(v) for k, v in dict(row, strategy="reuse_tx").items()}}}
                for row in rows]
    data = json_lines(ROWS)
    assert (mixed or len(data) == state["bytes"]) and not read_totals(run)[0]
    dest = pair_key(idx)
    assert not s3.list_objects_v2(Bucket=bucket, Prefix=dest)["KeyCount"]
    params = paired_query(label, dest)
    target = datetime.now(timezone.utc).replace(second=0, microsecond=0) + timedelta(minutes=1)
    if target.timestamp() - time.time() < 40:
        target += timedelta(minutes=1)
    pair = dict(index=idx, target=target.isoformat())
    if mixed:
        pair["orders"] = size
    pairs.append(pair)
    save()
    sched.create_schedule(
        Name=target_name, ScheduleExpression="at(" + target.strftime("%Y-%m-%dT%H:%M:%S") + ")",
        ScheduleExpressionTimezone="UTC", FlexibleTimeWindow={"Mode": "OFF"},
        Target={"Arn": "arn:aws:scheduler:::aws-sdk:athena:startQueryExecution",
                "RoleArn": out["RoleReference"], "Input": json.dumps(params),
                "RetryPolicy": {"MaximumRetryAttempts": 0, "MaximumEventAgeInSeconds": 60}})
    print(label, "target UTC", pair["target"], flush=True)
    pair["scheduled"] = True
    save()

    def elapsed():
        return round((time.monotonic() - start) * 1000)

    def batch_path():
        s3.put_object(Bucket=bucket, Key=dest, Body=data, IfNoneMatch="*",
                      ContentType="application/x-ndjson")
        upload = elapsed()
        if upload >= pair["wait_ms"]:
            raise RuntimeError("Missed intended batch cutoff")
        time.sleep(max(0, (pair["wait_ms"] - elapsed()) / 1000))
        while elapsed() < 150000:
            qid = find_query(params)
            if qid:
                result = finish_query(qid, label, start, paired_run=True)
                result.update(upload_ms=upload, observed_ms=elapsed())
                return result
            time.sleep(.3)
        raise RuntimeError("Scheduled query not found")

    def stream_path():
        with futures.ThreadPoolExecutor(max_workers=8) as pool:
            units = sum(pool.map(write_chunk, [requests[i:i+25] for i in range(0, len(rows), 25)]))
        ingest = elapsed()
        reads = 0
        while elapsed() < 150000:
            actual, rru = read_totals(run)
            reads += rru
            if actual == EXPECTED:
                return dict(input_wru=units, ingest_ms=ingest, probe_rru=reads,
                            groups=actual, observed_ms=elapsed())
            time.sleep(.3)
        raise RuntimeError("Stream result timeout")

    test = dict(run=run, base=base, strategy="reuse_tx")
    if mixed:
        test["orders"] = size
    state["runs"].append(test)
    save()
    time.sleep(max(0, target.timestamp() - time.time() - 20))
    with futures.ThreadPoolExecutor(max_workers=2) as pool:
        now = datetime.now(timezone.utc)
        start = time.monotonic()
        test["begin"] = now.isoformat()
        pair["wait_ms"] = round((target - now).total_seconds() * 1000)
        assert 18000 <= pair["wait_ms"] <= 21000
        batch_job = pool.submit(batch_path)
        stream_job = pool.submit(stream_path)
        test.update(stream_job.result())
        save()
        result = batch_job.result()
        state["batches"].append(result)
        save()
    print(label, "6/6 each, stream ms", test["observed_ms"], "batch ms", result["observed_ms"])


def clean_pairs():
    for idx, pair in enumerate(state.get("pairs", []), 2):
        assert pair["index"] == idx and 2 <= idx <= (7 if mixed else 5)
        dest = pair_key(idx)
        label = name + f"-pair{idx}"
        try:
            info = sched.get_schedule(Name=label)
            assert dest in info["Target"]["Input"] and info["Target"]["RoleArn"] == out["RoleReference"]
            sched.delete_schedule(Name=label)
        except sched.exceptions.ResourceNotFoundException:
            pass
        if s3.list_objects_v2(Bucket=bucket, Prefix=dest)["KeyCount"]:
            sample = fixture(pair["orders"])[0] if mixed else ROWS
            assert s3.get_object(Bucket=bucket, Key=dest)["Body"].read() == json_lines(sample)
            s3.delete_object(Bucket=bucket, Key=dest)
        assert not s3.list_objects_v2(Bucket=bucket, Prefix=dest)["KeyCount"]


def cleanup():
    # Only the resources and keys of the selected trial, never the week 1 stack.
    assert mixed or name == "report870-w2-"+str(state["start"]//1000)
    clean_pairs()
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
