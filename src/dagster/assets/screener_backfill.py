"""Rebuild missing dated Gold and Silver objects from retained daily Bronze."""

import argparse
import json
import os
from datetime import date, datetime, timedelta, timezone

from botocore.exceptions import ClientError

from lakehouse.assets.screener import _publish_metrics, _s3, build_gold, build_silver
from lakehouse.dedup import decode_bronze_listings


def get_optional(s3, bucket, key):
    try:
        return s3.get_object(Bucket=bucket, Key=key)
    except ClientError as error:
        if error.response["Error"]["Code"] not in ("NoSuchKey", "404"):
            raise
        return None


def put_json(s3, bucket, key, value):
    s3.put_object(Bucket=bucket, Key=key, ContentType="application/json",
                  Body=json.dumps(value, ensure_ascii=False).encode("utf-8"))


def rebuild(s3, bucket, day, *, apply=False):
    bronze_key = f"bronze/screener/date={day}/listings.jsonl"
    silver_key = f"silver/screener/date={day}/properties.json"
    gold_key = f"gold/screener/date={day}/kpis.json"
    existing = get_optional(s3, bucket, gold_key)
    gold = json.load(existing["Body"]) if existing else None
    if gold and gold.get("reconstructed_from") != bronze_key:
        return "existing Gold preserved"
    if gold:
        captured_at = datetime.fromisoformat(gold["snapshot_at"])
    else:
        bronze = get_optional(s3, bucket, bronze_key)
        if bronze is None:
            return "missing Bronze"
        captured_at = bronze["LastModified"].astimezone(timezone.utc)
        if captured_at.date() != day:
            raise ValueError(f"Bronze archive date disagrees with UTC object timestamp for {day}")
        silver = build_silver(decode_bronze_listings(bronze["Body"].read()), captured_at)
        gold = build_gold(silver)
        for document in (silver, gold):
            document["reconstructed_from"] = bronze_key
        if apply and get_optional(s3, bucket, silver_key) is None:
            put_json(s3, bucket, silver_key, silver)
    if apply:
        if not existing:
            put_json(s3, bucket, gold_key, gold)
        previous_day = day - timedelta(days=1)
        previous = get_optional(s3, bucket, f"gold/screener/date={previous_day}/kpis.json")
        history = json.load(previous["Body"]).get("historical_summary") if previous else None
        _publish_metrics(gold["summary"], gold["historical_summary"], history,
                         reconstructed_at=captured_at)
    return f"{'published' if apply else 'validated'} {gold['summary']['unique_properties']} properties"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("first", type=date.fromisoformat)
    parser.add_argument("last", type=date.fromisoformat)
    parser.add_argument("--apply", action="store_true", help="write dated objects and historical metrics")
    args = parser.parse_args()
    today = datetime.now(timezone.utc).date()
    if not args.first <= args.last < today:
        parser.error("enter an ordered range of past UTC dates")
    if args.apply and not os.getenv("VM_IMPORT_URL"):
        parser.error("VM_IMPORT_URL is required for --apply")
    s3 = _s3()
    missing = False
    for offset in range((args.last - args.first).days + 1):
        day = args.first + timedelta(days=offset)
        result = rebuild(s3, os.environ["S3_BUCKET"], day, apply=args.apply)
        print(f"{day} {result}", flush=True)
        missing |= result == "missing Bronze"
    return int(missing)


if __name__ == "__main__":
    raise SystemExit(main())
