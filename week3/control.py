"""Only manage the isolated alarm and synchronous probes for this trial."""
import argparse
import json
from pathlib import Path
from datetime import datetime, timezone
import boto3

TEMPLATE = Path(__file__).with_name("alarm.json")
TAGS = {"Project": "BatchVsEventReports", "Owner": "24110052"}


def scope(state):
    name = "report870-w3-" + str(state["start"] // 1000)
    if state["name"] != name or state.get("cleaned") or not state.get("function"):
        raise ValueError("Not an active week 3 trial")
    return name


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("action", choices=["create","remove","ok","error","history","check"])
    ap.add_argument("--state", type=Path, required=True)
    args = ap.parse_args()
    state = json.loads(args.state.read_text())
    name = scope(state)
    session = boto3.Session(region_name="us-east-1")
    cf, fn, cw = (session.client(s) for s in ["cloudformation","lambda","cloudwatch"])
    stack = cf.describe_stacks(StackName="Report870-Week1-24110052")["Stacks"][0]
    outputs = {o["OutputKey"]:o["OutputValue"] for o in stack["Outputs"]}
    info = fn.get_function(FunctionName=name)
    cfg = info["Configuration"]
    if (state["stack"] != stack["StackId"] or cfg["Role"] != outputs["RoleReference"]
            or not cfg["Role"].endswith("/LabRole") or not TAGS.items() <= info["Tags"].items()
            or cfg["Environment"]["Variables"].get("EXPERIMENT") != name
            or cfg["Environment"]["Variables"].get("METRICS") != outputs["ReportTable"]):
        raise ValueError("Unexpected trial function")
    alarm = name+"-errors"
    child = name+"-monitor"
    print(datetime.now(timezone.utc).isoformat(), name, args.action, flush=True)
    if args.action == "create":
        if cw.describe_alarms(AlarmNames=[alarm])["MetricAlarms"]:
            raise ValueError("Alarm already exists")
        cf.create_stack(StackName=child, TemplateBody=TEMPLATE.read_text(),
            Tags=[dict(Key=k,Value=v) for k,v in TAGS.items()],
            Parameters=[dict(ParameterKey="FunctionName", ParameterValue=name)])
        cf.get_waiter("stack_create_complete").wait(StackName=child, WaiterConfig={"Delay":4,"MaxAttempts":55})
        print("CREATE_COMPLETE")
        return
    trial = cf.describe_stacks(StackName=child)["Stacks"][0]
    if (not TAGS.items() <= {i["Key"]:i["Value"] for i in trial["Tags"]}.items()
            or trial["Parameters"] != [dict(ParameterKey="FunctionName",ParameterValue=name)]):
        raise ValueError("Unexpected alarm stack")
    resources = cf.list_stack_resources(StackName=child)["StackResourceSummaries"]
    if any(r["ResourceType"]!="AWS::CloudWatch::Alarm" or r.get("PhysicalResourceId",alarm)!=alarm for r in resources):
        raise ValueError("Wrong resources")
    if args.action == "remove":
        cf.delete_stack(StackName=trial["StackId"])
        cf.get_waiter("stack_delete_complete").wait(StackName=child, WaiterConfig={"Delay":4,"MaxAttempts":55})
        print("DELETE_COMPLETE")
        return
    live, = cw.describe_alarms(AlarmNames=[alarm])["MetricAlarms"]
    if (live["ActionsEnabled"] or any(live.get(k) for k in ["AlarmActions","OKActions","InsufficientDataActions"])
            or live["Dimensions"] != [{"Name":"FunctionName","Value":name}]
            or live["MetricName"]!="Errors" or live["Namespace"]!="AWS/Lambda"):
        raise ValueError("Unexpected alarm")
    print("State",live["StateValue"],"Actions disabled")
    if args.action == "history":
        hist = cw.describe_alarm_history(AlarmName=alarm,HistoryItemType="StateUpdate")["AlarmHistoryItems"]
        changes = []
        for h in reversed(hist):
            entry=json.loads(h["HistoryData"])
            changes.append(dict(utc=h["Timestamp"].astimezone(timezone.utc).isoformat(),before=entry["oldState"]["stateValue"],
                                after=entry["newState"]["stateValue"]))
        print(json.dumps(changes))
        args.state.with_name("transitions.json").write_text(json.dumps(changes,indent=2))
    if args.action in ("error","ok"):
        # Empty Records succeeds. A missing key fails before any data is processed.
        if args.action=="error" and live["StateValue"]!="OK":
            raise ValueError("Wait for an OK baseline")
        res=fn.invoke(FunctionName=name,InvocationType="RequestResponse",
                      Payload=b'{}' if args.action=="error" else b'{"Records":[]}')
        body=json.loads(res["Payload"].read())
        valid=(body.get("errorType")=="KeyError" and "Records" in body.get("errorMessage","")
               and res.get("FunctionError")) if args.action=="error" else body=={"runs":0}
        if not valid:
            raise RuntimeError("Unexpected probe result")
        print("Controlled KeyError" if args.action=="error" else "Zero writes")

if __name__ == "__main__":
    main()
