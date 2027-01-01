"""Cross-check actual alarm transitions, per-minute metrics and Lambda logs."""
import argparse
from datetime import datetime, timezone, timedelta
import json
from pathlib import Path
import boto3
from control import scope

HERE = Path(__file__).resolve().parent
UTC = timezone.utc


def verify(data):
    if not __debug__:
        raise RuntimeError("Run without -O")
    states = ["INSUFFICIENT_DATA", "OK", "ALARM", "OK"]
    assert data["actions"] is False and data["region"] == "us-east-1"
    assert len(data["history"]) == 3
    assert len(data["reports"]) == 3 and data["key_errors"] == 1
    times = []
    for i, (transition, start) in enumerate(zip(data["history"], data["reports"])):
        assert (transition["before"], transition["after"]) == tuple(states[i:i+2])
        t = datetime.fromisoformat(start)
        end = datetime.fromisoformat(transition["utc"])
        assert t.utcoffset() == end.utcoffset() == timedelta(0)
        assert t < end
        if i:
            assert datetime.fromisoformat(data["history"][i-1]["utc"]) < t
        times.append(t.replace(second=0, microsecond=0).isoformat())
    assert len(set(times)) == 3
    assert data["Invocations"] == dict.fromkeys(times, 1)
    assert data["Errors"] == dict(zip(times, [0, 1, 0]))
    assert times[1] == data["error_minute"]
    return [(datetime.fromisoformat(h["utc"]) - datetime.fromisoformat(t)).total_seconds()
            for h, t in zip(data["history"], data["reports"])]


def collect(state):
    name = scope(state)
    session = boto3.Session(region_name="us-east-1")
    cw, logs = (session.client(k) for k in ("cloudwatch", "logs"))
    alarm = name + "-errors"
    a, = cw.describe_alarms(AlarmNames=[alarm])["MetricAlarms"]
    if (a["Namespace"], a["MetricName"], a["Period"], a["Threshold"], a["Statistic"],
        a["Dimensions"]) != ("AWS/Lambda", "Errors", 60, 1, "Sum",
                               [{"Name": "FunctionName", "Value": name}]):
        raise ValueError("Unexpected alarm definition")
    result = dict(region="us-east-1", actions=a["ActionsEnabled"], history=[], reports=[])
    changes = cw.describe_alarm_history(AlarmName=alarm, HistoryItemType="StateUpdate",
                                        MaxRecords=100)
    if changes.get("NextToken"):
        raise ValueError("Too much history for a three-call trial")
    for item in reversed(changes["AlarmHistoryItems"]):
        entry = json.loads(item["HistoryData"])
        result["history"].append(dict(utc=item["Timestamp"].astimezone(UTC).isoformat(),
            before=entry["oldState"]["stateValue"], after=entry["newState"]["stateValue"]))
    pages = logs.get_paginator("filter_log_events").paginate(
        logGroupName="/aws/lambda/"+name, startTime=state["start"])
    result["key_errors"] = 0
    for page in pages:
        for row in page["events"]:
            msg = row["message"]
            t = datetime.fromtimestamp(row["timestamp"]/1000, UTC)
            if msg.startswith("REPORT RequestId:"):
                result["reports"].append(t.isoformat())
            if "[ERROR]" in msg and "KeyError" in msg and "Records" in msg:
                result["key_errors"] += 1
                result["error_minute"] = t.replace(second=0, microsecond=0).isoformat()
    for key in ["Invocations", "Errors"]:
        metrics = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=key,
            Dimensions=a["Dimensions"], Period=60, Statistics=["Sum"],
            StartTime=datetime.fromtimestamp(state["start"]/1000, UTC), EndTime=datetime.now(UTC))
        result[key] = {p["Timestamp"].astimezone(UTC).isoformat(): p["Sum"]
                       for p in metrics["Datapoints"]}
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--state", type=Path)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    if args.state or args.out:
        if not args.state or not args.out or HERE.parent in args.state.resolve().parents:
            parser.error("Supply private --state outside Git and a fresh --out")
        result = collect(json.loads(args.state.read_text()))
        print(json.dumps(result, indent=2))
        verify(result)
        with args.out.open("x", encoding="utf8", newline="\n") as f:
            print(json.dumps(result, indent=2, sort_keys=True), file=f)
    else:
        result = json.loads((HERE/"alarm_run.json").read_text())
    print("OK -> ALARM -> OK, seconds since REPORT", verify(result))
