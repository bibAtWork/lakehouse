"""Stable Silver property identifiers and the source offers behind each KPI price."""

from datetime import datetime, timezone
from collections import defaultdict
from itertools import combinations

from lakehouse.dedup import _number, _postcode, _timestamp, clean_record, offer_address


def _anchor(property_id):
    return int(property_id.removeprefix("property-"))


def assign_property_ids(dataset, previous):
    """Reuse a published ID. If a group splits, the original anchor retains it."""
    identities = previous.copy()
    claimed = set()
    all_ids = {int(source["listing_id"]) for row in dataset["listings"] for source in row["sources"]}
    for row in sorted(dataset["listings"], key=lambda item: item["group_id"]):
        members = {int(source["listing_id"]) for source in row["sources"]}
        prior = {previous[str(member)] for member in members if str(member) in previous}
        eligible = {value for value in prior - claimed if _anchor(value) in members or _anchor(value) not in all_ids}
        property_id = min(eligible, key=_anchor) if eligible else f"property-{min(members)}"
        claimed.add(property_id)
        row["property_id"] = property_id
        for listing_id in members:
            identities[str(listing_id)] = property_id
    return identities


def price_offers(dataset, rows, snapshot_at):
    """Choose one latest-seen offer per property and retain each source timeline."""
    by_id = {str(row["listing_id"]): row for row in rows}
    offers = {}
    epoch = datetime.min.replace(tzinfo=timezone.utc)
    for property_row in dataset["listings"]:
        priced = []
        for source in property_row["sources"]:
            listing_id = str(source["listing_id"])
            listing = by_id[listing_id]
            history = listing.get("price_history")
            if history is None:
                # Older Bronze stores the point-in-time price only.
                price = _number(listing.get("price"))
                history = [{"observed_at": snapshot_at.isoformat(), "price": str(price),
                            "manual_import": bool(listing.get("manual_import")), "source": "bronze_snapshot"}]
                if price is None or price <= 0:
                    history = []
            offer = {**source, "property_id": property_row["property_id"],
                     "first_seen_at": listing.get("first_seen_at"), "last_seen_at": listing.get("last_seen_at"),
                     "manual_import": bool(listing.get("manual_import")), "price_history": history}
            offers[listing_id] = offer
            if history:
                newest = history[-1]
                seen = _timestamp(offer["last_seen_at"]) or epoch
                observed = _timestamp(newest["observed_at"]) or epoch
                priced.append(((not offer["manual_import"], max(seen, observed), observed, -int(listing_id)), offer))
        property_row.pop("price_history", None)
        if priced:
            offer = max(priced, key=lambda value: value[0])[1]
            event = offer["price_history"][-1]
            property_row.update(price=event["price"], price_listing_id=offer["listing_id"],
                                price_observed_at=event["observed_at"])
    return offers


def offer_review(rows, baseline, candidate, published=None, limit=5):
    """Return IDs and aggregate evidence for review without names, addresses or URLs."""
    by_id = {str(row["listing_id"]): clean_record(row) for row in rows}

    def members(property_row):
        return tuple(sorted(str(source["listing_id"]) for source in property_row["sources"]))

    def describe(ids):
        postcodes = {_postcode(by_id.get(member, {}).get("postal_code")) for member in ids} - {None}
        return {"offers": len(ids), "conflicting_postcodes": len(postcodes) > 1, "listing_ids": list(ids[:limit])}

    before = {members(row) for row in baseline["listings"]}
    after = {members(row) for row in candidate["listings"]}
    owners = {member: group for group in after for member in group}
    largest = sorted(after, key=lambda group: (-len(group), group))
    prior = sorted((members(row) for row in (published or baseline)["listings"]),
                   key=lambda group: (-len(group), group))[0:1]
    review_addresses = defaultdict(list)
    for member in owners:
        listing = by_id[member]
        if (address := offer_address(listing)) and (price := _number(listing.get("price"))) and price > 0:
            review_addresses[address].append((member, price))
    separate = []
    for matches in review_addresses.values():
        for (left, price_left), (right, price_right) in combinations(sorted(matches), 2):
            if owners[left] != owners[right] and price_left != price_right:
                separate.append([left, right])
    return {
        "largest_groups": [describe(group) for group in largest[:limit] if len(group) > 1],
        "accepted_sample": [describe(group) for group in sorted(after, key=lambda group: (group in before, -len(group), group))
                            if len(group) > 1][:limit],
        "published_largest_group": [{**describe(group), "candidate_subgroups":
                                      sorted((sum(member in newer for member in group)
                                              for newer in {owners[m] for m in group if m in owners}), reverse=True)}
                                    for group in prior],
        "different_price_review_pairs": len(separate),
        "different_price_review_sample": sorted(separate)[:limit],
    }


def compare_gold(baseline, candidate):
    """Compare counts, price KPIs and historical regional medians on identical input."""
    scalars = ("unique_properties", "duplicate_listings", "median_price_per_sqm_eur",
               "asking_house_price_last_12m_properties", "average_asking_house_price_last_12m_eur")
    result = {key: {"before": baseline["summary"][key], "after": candidate["summary"][key]} for key in scalars}
    changes = []
    for series, period in (("price_per_sqm_by_region_month", "month"), ("price_per_sqm_by_region_quarter", "quarter")):
        def series_by_key(gold):
            return {(row["region"], row[period]): {"count": row["count"], "median_eur": row["median_eur"]}
                    for row in gold["historical_summary"][series]}

        old, new = series_by_key(baseline), series_by_key(candidate)
        for region, bucket in sorted(old.keys() | new.keys()):
            left, right = old.get((region, bucket)), new.get((region, bucket))
            if left != right:
                changes.append({"region": region, period: bucket, "before": left, "after": right})
    return {"kpis": result, "regional_median_changes": changes}
