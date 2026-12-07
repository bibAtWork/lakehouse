"""Rebuild missing dated Gold and Silver objects from retained daily Bronze."""

import argparse
from collections import Counter
import json
import os
from datetime import date, datetime, timedelta, timezone

from botocore.exceptions import ClientError

from lakehouse.assets.screener import (
    _publish_metrics, _s3, archived_address_history, build_gold, build_silver, latest_silver_state,
)
from lakehouse.dedup import address_parts, clean_record, decode_bronze_listings, matching_address
from lakehouse.offers import compare_gold, offer_review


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
        silver = build_silver(decode_bronze_listings(bronze["Body"].read()), captured_at, algorithm_version=4)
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


def compare_day(s3, bucket, day, baseline_state, candidate_state, review_limit):
    bronze_key = f"bronze/screener/date={day}/listings.jsonl"
    bronze = get_optional(s3, bucket, bronze_key)
    if bronze is None:
        return {"date": str(day), "status": "missing Bronze"}, baseline_state, candidate_state
    rows = decode_bronze_listings(bronze["Body"].read())
    archived = get_optional(s3, bucket, f"silver/screener/date={day}/properties.json")
    published = json.load(archived["Body"]) if archived else None
    observed_at = (datetime.fromisoformat(published["snapshot_at"]) if published
                   else bronze["LastModified"].astimezone(timezone.utc))
    baseline = build_silver(rows, observed_at, previous_ids=baseline_state.get("offer_identities"),
                            address_history=baseline_state.get("address_history"), algorithm_version=5)
    candidate = build_silver(rows, observed_at, previous_ids=candidate_state.get("offer_identities"),
                             address_history=candidate_state.get("address_history"))
    cleaned = map(clean_record, rows)
    recovered = sum(not all(address_parts(row)) and all(matching_address(row, candidate["address_history"]))
                    for row in cleaned)
    return {
        "date": str(day), "status": "compared", "bronze_rows": len(rows),
        "price_history_offers": sum(bool(row.get("price_history")) for row in rows),
        "published_algorithm": published.get("algorithm_version") if published else None,
        "baseline_algorithm": baseline["algorithm_version"], "candidate_algorithm": candidate["algorithm_version"],
        "recovered_addresses": recovered,
        "baseline_match_reasons": dict(Counter(item["reason"] for item in baseline["match_evidence"])),
        "candidate_match_reasons": dict(Counter(item["reason"] for item in candidate["match_evidence"])),
        **compare_gold(build_gold(baseline), build_gold(candidate)),
        "review": offer_review(rows, baseline, candidate, published, review_limit),
    }, {"offer_identities": baseline["offer_identities"], "address_history": baseline["address_history"]}, {
        "offer_identities": candidate["offer_identities"], "address_history": candidate["address_history"],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("first", type=date.fromisoformat)
    parser.add_argument("last", type=date.fromisoformat)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--apply", action="store_true", help="write dated objects and historical metrics")
    mode.add_argument("--compare", action="store_true", help="compare v5 with v6 in memory, without publishing")
    parser.add_argument("--review-limit", type=int, default=5, help="maximum groups, pairs, and listing IDs per review sample")
    args = parser.parse_args()
    today = datetime.now(timezone.utc).date()
    latest = today if args.compare else today - timedelta(days=1)
    if not args.first <= args.last <= latest:
        parser.error("enter an ordered range of past UTC dates")
    if not 1 <= args.review_limit <= 20:
        parser.error("review limit must be between 1 and 20")
    if args.apply and not os.getenv("VM_IMPORT_URL"):
        parser.error("VM_IMPORT_URL is required for --apply")
    s3 = _s3()
    missing = False
    bucket = os.environ["S3_BUCKET"]
    if args.compare:
        baseline = latest_silver_state(s3, bucket, (args.first - timedelta(days=1)).isoformat())
        if "address_history" not in baseline:
            baseline["address_history"] = archived_address_history(s3, bucket, args.first.isoformat())
        candidate = {**baseline}
    for offset in range((args.last - args.first).days + 1):
        day = args.first + timedelta(days=offset)
        if args.compare:
            report, baseline, candidate = compare_day(s3, bucket, day, baseline, candidate, args.review_limit)
            print(json.dumps(report), flush=True)
            missing |= report["status"] == "missing Bronze"
        else:
            result = rebuild(s3, bucket, day, apply=args.apply)
            print(f"{day} {result}", flush=True)
            missing |= result == "missing Bronze"
    return int(missing)


if __name__ == "__main__":
    raise SystemExit(main())
