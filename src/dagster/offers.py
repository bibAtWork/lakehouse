"""Stable Silver property identifiers and the source offers behind each KPI price."""

from datetime import datetime, timezone

from lakehouse.dedup import _number, _timestamp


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
