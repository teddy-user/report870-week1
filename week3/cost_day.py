"""Revisit a UTC billing day without exposing account-wide usage."""
from datetime import date, datetime, timedelta, timezone
import json
import argparse
import boto3
from botocore.exceptions import ClientError
from control import TAGS


def fetch(ce, day):
    period = {"Start": day.isoformat(), "End": (day + timedelta(days=1)).isoformat()}
    args = dict(TimePeriod=period, Granularity="DAILY", Metrics=["UnblendedCost"],
                GroupBy=[dict(Type="DIMENSION", Key="SERVICE")],
                Filter={"Tags": {"Key": "Project", "Values": [TAGS["Project"]]}})
    result = dict(period=period, filter="Project", observed=datetime.now(timezone.utc).isoformat())
    try:
        tags = ce.list_cost_allocation_tags(TagKeys=["Project"])["CostAllocationTags"]
        result["tag_status"] = [t["Status"] for t in tags if t["TagKey"] == "Project"]
    except ClientError as exc:
        result["tag_check"] = exc.response["Error"]["Code"]
    services = {}
    try:
        while True:
            page = ce.get_cost_and_usage(**args)
            row, = page["ResultsByTime"]
            if row["TimePeriod"] != period:
                raise ValueError("Unexpected date range")
            for group in row["Groups"]:
                key, = group["Keys"]
                if key in services:
                    raise ValueError("Repeated service")
                services[key] = group["Metrics"]["UnblendedCost"]
            if not page.get("NextPageToken"):
                break
            args["NextPageToken"] = page["NextPageToken"]
        result.update(estimated=row["Estimated"], services=services)
    except ClientError as exc:
        result["unavailable"] = exc.response["Error"]["Code"]
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("day", type=date.fromisoformat)
    args = parser.parse_args()
    print(json.dumps(fetch(boto3.client("ce", region_name="us-east-1"), args.day), indent=2))
