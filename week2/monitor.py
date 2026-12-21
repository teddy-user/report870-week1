"""Monitor only a live, isolated week 2 Lambda function in the approved lab."""
import argparse
from datetime import datetime, timezone, timedelta
import json
from pathlib import Path
import boto3
from botocore.exceptions import ClientError

TAGS = {"Project": "BatchVsEventReports", "Owner": "24110052"}
REGION = "us-east-1"


def alarm_spec(name):
    return dict(AlarmName=name + "-errors", AlarmDescription="Week 2 Lambda error check",
                Namespace="AWS/Lambda", MetricName="Errors", Statistic="Sum",
                Dimensions=[dict(Name="FunctionName", Value=name)], Period=60,
                EvaluationPeriods=1, DatapointsToAlarm=1, Threshold=1,
                ComparisonOperator="GreaterThanOrEqualToThreshold",
                ActionsEnabled=False, TreatMissingData="missing",
                Tags=[dict(Key=k, Value=v) for k, v in TAGS.items()])


def describe(cw, spec):
    matches = cw.describe_alarms(AlarmNames=[spec["AlarmName"]])
    if matches.get("CompositeAlarms"):
        raise ValueError("Unexpected composite alarm")
    alarms = matches["MetricAlarms"]
    if not alarms:
        return None
    alarm, = alarms
    for key, value in spec.items():
        if key != "Tags" and alarm.get(key) != value:
            raise ValueError("Unexpected alarm configuration: " + key)
    if any(alarm.get(k) for k in ("AlarmActions", "OKActions", "InsufficientDataActions")):
        raise ValueError("Unexpected alarm actions")
    return alarm


def manage(cw, name, action):
    spec = alarm_spec(name)
    alarm = describe(cw, spec)
    if action == "create":
        if alarm:
            raise ValueError("Refusing to overwrite an alarm")
        cw.put_metric_alarm(**spec)
        return "created"
    if action == "remove":
        if alarm:
            tags = cw.list_tags_for_resource(ResourceARN=alarm["AlarmArn"])["Tags"]
            if not TAGS.items() <= {t["Key"]: t["Value"] for t in tags}.items():
                raise ValueError("Unexpected ownership")
            cw.delete_alarms(AlarmNames=[spec["AlarmName"]])
        return "removed" if not describe(cw, spec) else "pending"
    return alarm["StateValue"] if alarm else "absent"


def metrics(cw, name, start, end):
    result = {}
    for metric in ("Invocations", "Errors", "Throttles", "Duration"):
        stats = ["Maximum", "Sum", "SampleCount"] if metric == "Duration" else ["Sum"]
        points = cw.get_metric_statistics(
            Namespace="AWS/Lambda", MetricName=metric,
            Dimensions=[dict(Name="FunctionName", Value=name)],
            StartTime=start, EndTime=end, Period=60, Statistics=stats)["Datapoints"]
        result[metric] = [{"utc": p["Timestamp"].astimezone(timezone.utc).isoformat(), **{s: p[s] for s in stats}}
                          for p in sorted(points, key=lambda p: p["Timestamp"])]
    return result


def total(points, key="Sum"):
    return sum(p[key] for p in points) if points else None


def reconcile(data):
    usage = data["logs"]
    series = data["metrics"]
    counts = {k: total(series[k]) for k in ("Invocations", "Errors", "Throttles")}
    samples = total(series["Duration"], "SampleCount")
    ok = (counts["Invocations"] == samples == usage["calls"] and usage["calls"] > 0
          and counts["Errors"] == 0 and counts["Throttles"] == 0 and usage["errors"] == 0
          and data["groups_match"] and usage["records"] == data["orders"] * 23 // 10)
    return dict(**counts, duration_samples=samples,
                max_ms=max((p["Maximum"] for p in series["Duration"]), default=None),
                mean_ms=round(total(series["Duration"]) / samples, 3) if samples else None,
                healthy=ok)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["create", "status", "remove", "collect"])
    parser.add_argument("--state", required=True, type=Path)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    if (args.action == "collect") != bool(args.out):
        parser.error("--out is required for collect only")
    state = json.loads(args.state.read_text())
    name = state["name"]
    if name != "report870-w2-" + str(state["start"] // 1000) or state.get("cleaned"):
        raise ValueError("Invalid or closed trial")
    session = boto3.Session(region_name=REGION)
    stack = session.client("cloudformation").describe_stacks(
        StackName="Report870-Week1-24110052")["Stacks"][0]
    role = next(o["OutputValue"] for o in stack["Outputs"] if o["OutputKey"] == "RoleReference")
    fn = session.client("lambda").get_function(FunctionName=name)
    cfg = fn["Configuration"]
    if (stack["StackId"] != state["stack"] or cfg["Role"] != role or not role.endswith("/LabRole")
            or cfg["Environment"]["Variables"].get("EXPERIMENT") != name):
        raise ValueError("Function outside trial")
    cw = session.client("cloudwatch")
    if args.action != "collect":
        print(manage(cw, name, args.action))
        return
    run, = state["runs"]
    usage = run["usage"]
    start = datetime.fromtimestamp(state["start"] / 1000, timezone.utc).replace(second=0, microsecond=0)
    end = datetime.now(timezone.utc).replace(second=0, microsecond=0) + timedelta(minutes=1)
    try:
        status = manage(cw, name, "status")
    except ClientError as exc:
        if exc.response["Error"]["Code"] not in ("AccessDenied", "AccessDeniedException"):
            raise
        status = "access_denied"
    transitions = []
    if status not in ("access_denied", "absent"):
        try:
            history = cw.describe_alarm_history(AlarmName=alarm_spec(name)["AlarmName"],
                                                HistoryItemType="StateUpdate", StartDate=start)
            for item in history["AlarmHistoryItems"]:
                values = json.loads(item["HistoryData"])
                transitions.append(dict(utc=item["Timestamp"].astimezone(timezone.utc).isoformat(),
                                        previous=values["oldState"]["stateValue"],
                                        current=values["newState"]["stateValue"]))
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in ("AccessDenied", "AccessDeniedException"):
                raise
            transitions = None
    data = dict(region=REGION, transitions=transitions, orders=state["order_count"], groups_match=run["final_match"],
                logs={k: usage[k] for k in ("calls", "records", "errors", "conflicts", "billed_ms")},
                alarm=status, start_utc=start.isoformat(), end_exclusive_utc=end.isoformat(),
                metrics=metrics(cw, name, start, end))
    summary = reconcile(data)
    print(status, summary)
    with args.out.open("x", encoding="utf-8", newline="\n") as dest:
        print(json.dumps(data, indent=2, sort_keys=True), file=dest)


if __name__ == "__main__":
    try:
        main()
    except ClientError as error:
        raise SystemExit(f"{error.operation_name}: {error.response['Error']['Code']}") from None
