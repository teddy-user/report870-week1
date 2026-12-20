"""Correlate interleaved Lambda logs by stream and request, never by client time."""
from collections import defaultdict
import json
import re


def by_run(events):
    # A stream processes one invocation at a time. stdout can reach CloudWatch
    # just after REPORT, so use the next START in that stream as the boundary.
    streams = defaultdict(list)
    for event in events:
        msg = event["message"]
        if msg.startswith("INIT_START"):
            continue
        batches = streams[event["logStreamName"]]
        if msg.startswith("START RequestId:"):
            batches.append([])
        if not batches:
            raise ValueError("Unassigned log entry, check CloudWatch")
        batches[-1].append(event)

    results = defaultdict(list)
    for batches in streams.values():
        for batch in batches:
            messages = [e["message"] for e in batch]
            request = messages[0].split()[2]
            reports = [m for m in messages if m.startswith("REPORT RequestId:")]
            if (len(reports) != 1 or request != reports[0].split()[2]
                    or not re.search(r"Billed Duration: (\d+) ms", reports[0])):
                raise ValueError("Missing or mismatched billing record")
            keys = [json.loads(m.split("REPORT870 ", 1)[1])["run"]
                    for m in messages if "REPORT870 " in m]
            # Mapping BatchSize=80, one run at a time, one chunk per invocation.
            if len(keys) != 1:
                raise ValueError("Failed or mixed invocation, inspect logs before comparing")
            results[keys[0]].extend(batch)
    return results
