"""Read-only check of stack controls and project-scoped billing. No IAM changes."""
import argparse
import json
from datetime import timedelta, datetime, timezone
from pathlib import Path
import boto3
from botocore.exceptions import ClientError
from control import scope, TAGS


def review(state):
    name=scope(state)
    session=boto3.Session(region_name="us-east-1")
    cf,fn,ddb,s3,iam,ce=(session.client(k) for k in
                         ["cloudformation","lambda","dynamodb","s3","iam","ce"])
    stack=cf.describe_stacks(StackName="Report870-Week1-24110052")["Stacks"][0]
    if stack["StackId"]!=state["stack"]:
        raise ValueError("Wrong lab")
    out={k["OutputKey"]:k["OutputValue"] for k in stack["Outputs"]}
    bucket=out["RawPath"].split("/")[2]
    fncfg=fn.get_function(FunctionName=name)
    src=ddb.describe_table(TableName=out["IngestTable"])["Table"]
    sink=ddb.describe_table(TableName=out["ReportTable"])["Table"]
    mapping=fn.get_event_source_mapping(UUID=state["uuid"])
    filters=mapping["FilterCriteria"]["Filters"]
    entries=[json.loads(f["Pattern"]) for f in filters]
    cfg=fncfg["Configuration"]
    checks=dict(region=out["Region"],lab_role=cfg["Role"]==out["RoleReference"] and cfg["Role"].endswith("/LabRole"),
        tags=TAGS.items()<=fncfg["Tags"].items(), mapping=mapping["State"],
        source_matches=mapping["EventSourceArn"]==src["LatestStreamArn"],
        target_matches=cfg["Environment"]["Variables"]["METRICS"]==sink["TableName"],
        only_trial=entries==[{"dynamodb":{"NewImage":{"experiment":{"S":[name]}}}}],
        max_retries=mapping["MaximumRetryAttempts"],max_age_seconds=mapping["MaximumRecordAgeInSeconds"])
    try:
        checks["s3_block"]=s3.get_public_access_block(Bucket=bucket)["PublicAccessBlockConfiguration"]
        checks["s3_encryption"]=s3.get_bucket_encryption(Bucket=bucket)["ServerSideEncryptionConfiguration"]["Rules"][0]["ApplyServerSideEncryptionByDefault"]["SSEAlgorithm"]
    except ClientError as e:
        checks["s3_check"]=e.response["Error"]["Code"]
    try:
        role=iam.get_role(RoleName="LabRole")["Role"]
        checks["scheduler_trust"]=any("scheduler.amazonaws.com" in str(x["Principal"]) and x["Effect"]=="Allow"
                for x in role["AssumeRolePolicyDocument"]["Statement"])
        checks["managed_policies"]=len(iam.list_attached_role_policies(RoleName="LabRole")["AttachedPolicies"])
        checks["inline_policies"]=len(iam.list_role_policies(RoleName="LabRole")["PolicyNames"])
    except ClientError as e:
        checks["iam_check"]=e.response["Error"]["Code"]
    day=datetime.now(timezone.utc).date()
    period={"Start":day.isoformat(),"End":(day+timedelta(days=1)).isoformat()}
    billing={"period":period,"filter":"Project"}
    try:
        query=ce.get_cost_and_usage(TimePeriod=period,Granularity="DAILY",Metrics=["UnblendedCost"],
              GroupBy=[dict(Type="DIMENSION",Key="SERVICE")],
              Filter={"Tags":{"Key":"Project","Values":[TAGS["Project"]]}})
        row,=query["ResultsByTime"]
        billing.update(estimated=row["Estimated"],services={g["Keys"][0]:g["Metrics"]["UnblendedCost"]
                       for g in row["Groups"]},more=bool(query.get("NextPageToken")))
    except ClientError as e:
        billing["unavailable"]=e.response["Error"]["Code"]
    return {"observed":datetime.now(timezone.utc).isoformat(),"controls":checks,"billing":billing}


if __name__=="__main__":
    ap=argparse.ArgumentParser()
    ap.add_argument("--state",type=Path,required=True)
    args=ap.parse_args()
    result=json.dumps(review(json.loads(args.state.read_text())),indent=2)
    args.state.with_name("review.json").write_text(result)
    print(result)
