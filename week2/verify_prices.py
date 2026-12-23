"""Check us-east-1 list prices against AWS public offers. No AWS credentials needed."""
from decimal import Decimal
import json
from urllib.request import urlopen
from audit_paired import RATES

USAGE = {
    "AmazonAthena": {"USE1-DataScannedInTB": "athena_tb"},
    "AWSEvents": {"USE1-ScheduledInvocation": "schedule"},
    "AmazonS3": {"Requests-Tier1": "s3_put"},
    "AWSLambda": {"Request": "invocation", "Lambda-GB-Second": "gb_second"},
    "AmazonDynamoDB": {"WriteRequestUnits": "write", "ReadRequestUnits": "read"},
}


def prices(offer, mapping):
    result = {}
    for sku, product in offer["products"].items():
        usage = product["attributes"].get("usagetype")
        if usage not in mapping:
            continue
        for term in offer["terms"]["OnDemand"].get(sku, {}).values():
            for dim in term["priceDimensions"].values():
                price = Decimal(dim["pricePerUnit"]["USD"])
                if price > 0:
                    result.setdefault(mapping[usage], []).append((Decimal(dim["beginRange"]), price))
    return {k: min(v)[1] for k, v in result.items()}


def main():
    for service, mapping in USAGE.items():
        url = ("https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/"
               + service + "/current/us-east-1/index.json")
        with urlopen(url, timeout=40) as response:
            offer = json.load(response)
        expected = {key: Decimal(RATES[key]) for key in mapping.values()}
        actual = prices(offer, mapping)
        print(service, offer["publicationDate"], actual)
        if expected != actual:
            raise SystemExit("Catalog differs from the 23 December assumptions. Review before repricing.")


if __name__ == "__main__":
    main()
