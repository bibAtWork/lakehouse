"""Deterministic cross-portal property matching over screener source records."""

from bisect import bisect_right
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from itertools import combinations
import json
from statistics import mean, median
import re
import unicodedata


# Conservative quality bounds for ordinary German residential asking prices.
# They flag suspect observations; source price and area remain in Silver.
MIN_PRICE_PER_SQM_AREA_M2 = Decimal("20")
MIN_PRICE_PER_SQM_EUR = Decimal("500")
MAX_PRICE_PER_SQM_EUR = Decimal("20000")

# Indicative PLZ3 market baskets. These are postal areas, not district borders.
REGION_POSTAL_PREFIXES = {
    "Reutlingen": {"727"},
    "Tübingen": {"720"},
    "Stuttgarter Speckgürtel": {str(prefix) for prefix in range(707, 716)},
}
HOUSE_TYPES = {"detached_house", "semi_detached_house", "multi_family_house", "terraced_house", "house_unspecified"}
AREA_FACTOR = Decimal("1.02")
REPOST_MIN_DISTINCT_WORDS = 45
PROJECT_OFFER = re.compile(
    r"\b(?:projektiert\w*|projektierung\w*|musterh(?:aus|äuser)\w*|"
    r"beispielh(?:aus|äuser)\w*|planungsbeispiel\w*|ausbauhaus\w*|"
    r"fertighaus\w*|neubauprojekt\w*|noch zu bauen|frei planbar|"
    r"bauen sie|wir bauen|beispielbild\w*|beispielhafte darstellung|"
    r"fertigstellung[^.!?\n]{0,80}\b(?:geplant|vorgesehen|voraussichtlich))\b",
    re.I,
)


def decode_bronze_listings(payload):
    """Split NDJSON on its record delimiter, preserving Unicode inside descriptions.

    The portal's house type is set aside as portal_property_type so duplicate matching does not
    see it: only some providers state one. apply_portal_types adds it back afterwards.
    """
    rows = [json.loads(line) for line in payload.split(b"\n") if line.strip()]
    for row in rows:
        if "property_type" in row:
            row["portal_property_type"] = row.pop("property_type")
    return rows


# Portal names that differ from Silver's. "other" says nothing, so title or model evidence may.
PORTAL_PROPERTY_TYPES = {
    "single_family_house": "detached_house", "bungalow": "detached_house",
    "villa": "detached_house", "farmhouse": "detached_house", "other": None,
}


def apply_portal_types(listings):
    """Classify matched listings by the portal's house type, where it states one."""
    result = []
    for row in listings:
        stated = row.get("portal_property_type")
        kind = PORTAL_PROPERTY_TYPES.get(stated, stated)
        if kind:
            row = {**row, "property_type": kind, "property_type_source": "portal"}
        result.append(row)
    return result


def classify_title_property_type(row):
    """Use explicit listing-title evidence when an imported property's type is missing."""
    if row.get("property_type"):
        return row
    title = (row.get("title") or "").casefold().translate(str.maketrans({
        "ä": "ae", "ö": "oe", "ü": "ue", "ß": "ss",
    }))
    kind = None
    if re.search(r"\bmehrfamilienhaus\b|\bzweifamilienhaus\b", title):
        kind = "multi_family_house"
    elif re.search(r"\bdoppelhaushaelfte\b|\bdoppelhaus\b", title):
        kind = "semi_detached_house"
    elif re.search(r"\breihen(?:mittel|end)?haus\b", title):
        kind = "terraced_house"
    elif re.search(r"\beinfamilienhaus\b|\bfreistehendes haus\b|\bbungalow\b|\bvilla\b", title):
        kind = "detached_house"
    elif not re.search(r"\bwohnung\b|\bapartment\b|\bpenthouse\b|\bmaisonette\b", title) and re.search(r"\bhaus\b|\bhaeuser\b", title):
        kind = "house_unspecified"
    if kind:
        row = row.copy()
        row["property_type"] = kind
        row["property_type_source"] = "explicit_title"
    return row


def _text(value):
    if value is None:
        return None
    german = str(value).casefold().translate(str.maketrans({
        "ä": "ae", "ö": "oe", "ü": "ue", "ß": "ss",
    }))
    folded = unicodedata.normalize("NFKD", german)
    result = "".join(char for char in folded if char.isalnum() and not unicodedata.combining(char))
    return result or None


def _street(value):
    street = _text(value)
    return street + "asse" if street and street.endswith("str") else street


_GERMAN_STATES = {_text(state) for state in (
    "Baden-Württemberg", "Bayern", "Berlin", "Brandenburg", "Bremen", "Hamburg",
    "Hessen", "Mecklenburg-Vorpommern", "Niedersachsen", "Nordrhein-Westfalen",
    "Rheinland-Pfalz", "Saarland", "Sachsen", "Sachsen-Anhalt", "Schleswig-Holstein",
    "Thüringen",
)}


def _city(value):
    if not value:
        return None
    parts = re.split(r"\s+[-–—]\s+", str(value), maxsplit=1)
    return _text(parts[1] if len(parts) == 2 and _text(parts[0]) in _GERMAN_STATES else value)


def _postcode(value):
    match = re.fullmatch(r"(?:PLZ\s+|DE?\s*-\s*)?([0-9]{5})", str(value).strip(), re.I)
    return match[1] if match else None


def _house_number(value):
    match = re.fullmatch(r"([0-9]+)\s*([a-z]?)", str(value).strip().lower())
    return match[1] + match[2] if match else None


_FULL_ADDRESS = re.compile(
    r"^\s*(?P<street>[^,\d]+?)\s+(?P<number>\d+\s*[a-zA-Z]?)\s*,\s*"
    r"(?P<postal>\d{5})\s+(?P<city>[^,]+)(?:,|$)"
)


def clean_record(row):
    """Fill structured address gaps only from an unambiguous German full address."""
    result = row.copy()
    for field in ("title", "city", "postal_code", "street", "house_number"):
        if isinstance(result.get(field), str):
            result[field] = result[field].strip() or None
    match = _FULL_ADDRESS.match(result.get("address_text") or "")
    if match and (result.get("postal_code") is None or
                  _postcode(result["postal_code"]) == match["postal"]) and (
                      result.get("city") is None or _city(result["city"]) == _city(match["city"])):
        result["street"] = result.get("street") or match["street"].strip()
        result["house_number"] = result.get("house_number") or match["number"].replace(" ", "")
        result["postal_code"] = result.get("postal_code") or match["postal"]
        result["city"] = result.get("city") or match["city"].strip()
    return result


def _number(value):
    if value is None or value == "":
        return None
    try:
        number = Decimal(str(value))
        return number if number.is_finite() else None
    except (InvalidOperation, ValueError):
        return None


def price_per_sqm_quality(row):
    """Classify a ratio without discarding or rewriting the source observation."""
    price, area = _number(row.get("price")), _number(row.get("living_area_m2"))
    if price is None or area is None:
        return {"status": "insufficient_data", "reason": "missing_price_or_area", "value_eur": None}
    if not price.is_finite() or not area.is_finite() or price <= 0 or area <= 0:
        return {"status": "implausible", "reason": "non_positive_or_non_finite", "value_eur": None}
    ratio = price / area
    value = float(ratio)
    if area < MIN_PRICE_PER_SQM_AREA_M2:
        reason = "living_area_below_20_m2"
    elif ratio < MIN_PRICE_PER_SQM_EUR:
        reason = "below_500_eur"
    elif ratio > MAX_PRICE_PER_SQM_EUR:
        reason = "above_20000_eur"
    else:
        reason = None
    return {"status": "implausible" if reason else "plausible", "reason": reason,
            "value_eur": value}


def annotate_price_per_sqm(row):
    row["price_per_sqm_quality"] = price_per_sqm_quality(row)
    return row


def _timestamp(value):
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed.astimezone(timezone.utc) if parsed.tzinfo else None
    except ValueError:
        return None


def match_reason(left, right):
    """Check explicit location conflicts before comparing same-price listings."""
    price = _number(left.get("price"))
    if price is None or price != _number(right.get("price")):
        return None
    post_left, post_right = _postcode(left.get("postal_code")), _postcode(right.get("postal_code"))
    if post_left and post_right and post_left != post_right:
        return None
    city_left, city_right = _city(left.get("city")), _city(right.get("city"))
    street_left = (_street(left.get("street")), _house_number(left.get("house_number")))
    street_right = (_street(right.get("street")), _house_number(right.get("house_number")))
    if all(street_left) and all(street_right):
        if street_left != street_right:
            return None
        if city_left and city_left == city_right:
            return "address"
    same_place = (city_left == city_right if city_left and city_right
                  else post_left is not None and post_left == post_right)
    equal = (
        _text(left.get("title")) is not None and _text(left.get("title")) == _text(right.get("title")),
        _number(left.get("living_area_m2")) is not None and
        _number(left.get("living_area_m2")) == _number(right.get("living_area_m2")),
        _number(left.get("plot_area_m2")) is not None and
        _number(left.get("plot_area_m2")) == _number(right.get("plot_area_m2")),
        same_place,
        _number(left.get("build_year")) is not None and
        _number(left.get("build_year")) == _number(right.get("build_year")),
    )
    return "attributes" if sum(equal) >= 3 else None


def _tokens(row):
    price = _number(row.get("price"))
    if price is None:
        return []
    city, street, house = (_city(row.get("city")), _street(row.get("street")),
                           _house_number(row.get("house_number")))
    tokens = [(price, "address", city, street, house)] if all((city, street, house)) else []
    attributes = {
        "title": [_text(row.get("title"))],
        "living": [_number(row.get("living_area_m2"))],
        "plot": [_number(row.get("plot_area_m2"))],
        "place": [city, _postcode(row.get("postal_code"))],
        "year": [_number(row.get("build_year"))],
    }
    present = {key: set(value) - {None} for key, value in attributes.items()}
    for keys in combinations((key for key in attributes if present[key]), 3):
        for first in present[keys[0]]:
            for second in present[keys[1]]:
                for third in present[keys[2]]:
                    tokens.append((price, "attributes", keys, first, second, third))
    return tokens


def address_parts(row):
    return (_postcode(row.get("postal_code")), _city(row.get("city")),
            _street(row.get("street")), _house_number(row.get("house_number")))


def offer_address(row):
    """The full address and living area needed to carry an established offer link."""
    location = address_parts(row)
    area = _number(row.get("living_area_m2"))
    return (*location, area) if all(location) and area and area > 0 else None


def record_full_addresses(rows, history):
    """Keep one consistent observed address for each portal listing."""
    for raw in rows:
        address = address_parts(clean_record(raw))
        if not all(address):
            continue
        key = str(raw["listing_id"])
        if key not in history:
            history[key] = list(address)
        elif history[key] != list(address):
            history[key] = None
    return history


def matching_address(row, history):
    current = address_parts(row)
    if all(current) or not all(current[:2]):
        return current
    previous = history.get(str(row["listing_id"]))
    if previous and all(known is None or known == prior for known, prior in zip(current, previous)):
        return tuple(previous)
    return current


def matching_type(row):
    kind = row.get("property_type")
    if kind:
        return kind
    title = row.get("title") or ""
    apartment = re.search(r"\b(?:eigentumswohnung|etagenwohnung|dachgeschosswohnung|erdgeschosswohnung|"
                          r"einliegerwohnung|wohnung|apartment|penthouse|maisonette)\b", title, re.I)
    if apartment:
        house = re.search(r"\b(?:haus|einfamilienhaus|zweifamilienhaus|mehrfamilienhaus|"
                          r"reihen(?:mittel|end)?haus|doppelhaushälfte|bungalow|villa)\b", title, re.I)
        if not house or apartment.start() < house.start():
            return "apartment"
        return classify_title_property_type(row).get("property_type") or "house_unspecified"
    return classify_title_property_type(row).get("property_type")


def close_area(left, right):
    return (left is not None and right is not None and 0 < min(left, right)
            and max(left, right) <= min(left, right) * AREA_FACTOR)


def has_conflict(left, right):
    return any(a is not None and b is not None and a != b for a, b in zip(left, right))


def repost_description(value):
    """Keep the text and numbers while normalizing surface formatting."""
    words = tuple(re.findall(r"[^\W_]+", unicodedata.normalize("NFKC", value or "").casefold()))
    return words if len(set(words)) >= REPOST_MIN_DISTINCT_WORDS else None


def verified_groups(rows, previous_ids, address_history, allow_reposts):
    """Resolve strong address matches first, then mutually unique house matches."""
    addresses = [matching_address(row, address_history) for row in rows]
    kinds = [matching_type(row) for row in rows]
    living = [_number(row.get("living_area_m2")) for row in rows]
    plots = [_number(row.get("plot_area_m2")) for row in rows]
    facts = [(_number(row.get("rooms")), _number(row.get("build_year"))) for row in rows]
    units = [(_text(row.get("unit_number")), _text(row.get("floor"))) for row in rows]
    parents = list(range(len(rows)))
    groups = {i: [i] for i in parents}
    evidence = []
    house_groups = {i for i, kind in enumerate(kinds) if kind in HOUSE_TYPES}

    def root(index):
        while parents[index] != index:
            parents[index] = parents[parents[index]]
            index = parents[index]
        return index

    def conflict(i, j, *, ignore_rooms=False):
        if has_conflict(addresses[i], addresses[j]):
            return True
        if kinds[i] == "apartment" or kinds[j] == "apartment":
            return (kinds[i] != kinds[j] or not units[i][0] or not units[j][0]
                    or has_conflict(units[i], units[j]) or not close_area(living[i], living[j]))
        if kinds[i] not in HOUSE_TYPES and kinds[j] not in HOUSE_TYPES:
            return False
        types = {kinds[i], kinds[j]} - {None, "house_unspecified"}
        fact_start = int(ignore_rooms)
        return (len(types) > 1 or has_conflict(facts[i][fact_start:], facts[j][fact_start:])
                or any(a is not None and b is not None and not close_area(a, b)
                       for a, b in ((living[i], living[j]), (plots[i], plots[j]))))

    def compatible(i, j, *, ignore_rooms=False):
        return all(not conflict(a, b, ignore_rooms=ignore_rooms)
                   for a in groups[root(i)] for b in groups[root(j)])

    def join(i, j, reason, *, ignore_rooms=False):
        left, right = sorted((root(i), root(j)))
        if left == right or not compatible(i, j, ignore_rooms=ignore_rooms):
            return
        parents[right] = left
        groups[left].extend(groups.pop(right))
        if right in house_groups:
            house_groups.add(left)
            house_groups.remove(right)
        evidence.append({"left": rows[i]["listing_id"], "right": rows[j]["listing_id"], "reason": reason})

    by_address = defaultdict(list)
    legacy = defaultdict(list)
    by_postcode = defaultdict(list)
    for i, row in enumerate(rows):
        address, kind, area = addresses[i], kinds[i], living[i]
        if area and area > 0 and all(address):
            by_address[address].append(i)
        if kind in HOUSE_TYPES and area and area > 0 and plots[i] and plots[i] > 0 and address[0]:
            by_postcode[address[0]].append(i)
        elif kind not in HOUSE_TYPES and kind != "apartment":
            # Use recovered address components for legacy comparisons without exporting them.
            legacy_row = {**row, **dict(zip(("postal_code", "city", "street", "house_number"), address))}
            for token in _tokens(legacy_row):
                legacy[token].append((i, legacy_row))

    for indexes in by_address.values():
        for i, j in combinations(indexes, 2):
            if not close_area(living[i], living[j]):
                continue
            if kinds[i] == kinds[j] == "apartment":
                join(i, j, "apartment_unit")
            elif kinds[i] in HOUSE_TYPES or kinds[j] in HOUSE_TYPES:
                join(i, j, "full_address_area")
            elif (p := previous_ids.get(str(rows[i]["listing_id"]))) and p == previous_ids.get(str(rows[j]["listing_id"])):
                join(i, j, "established_offer")

    for entries in legacy.values():
        for (i, left), (j, right) in combinations(entries, 2):
            a, b = root(i), root(j)
            if a != b and a not in house_groups and b not in house_groups and (reason := match_reason(left, right)):
                join(i, j, reason)

    candidates = defaultdict(set)
    pairs = {}
    for indexes in by_postcode.values():
        indexes.sort(key=lambda i: (living[i], i))
        areas = [living[i] for i in indexes]
        for position, i in enumerate(indexes):
            stop = bisect_right(areas, living[i] * AREA_FACTOR, lo=position + 1)
            for j in indexes[position + 1:stop]:
                a, b = root(i), root(j)
                if (a == b or (addresses[i][3] and addresses[j][3])
                        or rows[i].get("provider") == rows[j].get("provider")
                        or not close_area(plots[i], plots[j]) or not compatible(i, j)):
                    continue
                candidates[a].add(b)
                candidates[b].add(a)
                pairs.setdefault(tuple(sorted((a, b))), []).append((i, j))

    for (a, b), links in pairs.items():
        if candidates[a] == {b} and candidates[b] == {a} and len(links) == 1:
            join(*links[0], "house_areas")

    if allow_reposts:
        reposts = defaultdict(list)
        for postcode, indexes in by_postcode.items():
            for i in indexes:
                row = rows[i]
                provider, year = row.get("provider"), facts[i][1]
                if provider and year and year > 0 and (description := repost_description(row.get("description"))):
                    reposts[provider, postcode, year, description].append(i)
        for indexes in reposts.values():
            roots = {root(i) for i in indexes}
            if len(roots) < 2:
                continue
            members = [i for group in roots for i in groups[group]]
            if any(PROJECT_OFFER.search(f"{rows[i].get('title') or ''}\n{rows[i].get('description') or ''}")
                   for i in members):
                continue
            if any(not compatible(a, b, ignore_rooms=True) for a, b in combinations(sorted(roots), 2)):
                continue
            for i in indexes[1:]:
                join(indexes[0], i, "same_portal_repost", ignore_rooms=True)

    return {key: [rows[i] for i in indexes] for key, indexes in groups.items()}, evidence


def legacy_groups(rows, previous_ids):
    parents = list(range(len(rows)))

    def root(index):
        while parents[index] != index:
            parents[index] = parents[parents[index]]
            index = parents[index]
        return index

    seen = defaultdict(list)
    evidence = []
    for index, row in enumerate(rows):
        for token in _tokens(row):
            for previous in seen[token]:
                if root(previous) == root(index):
                    continue
                reason = match_reason(rows[previous], row)
                if reason:
                    parents[root(index)] = root(previous)
                    evidence.append({"left": rows[previous]["listing_id"],
                                     "right": row["listing_id"], "reason": reason})
            seen[token].append(index)
    groups = defaultdict(list)
    for index, row in enumerate(rows):
        groups[root(index)].append(row)
    if previous_ids:
        confirmed = {}
        for group, members in list(groups.items()):
            signatures = {(previous_ids.get(str(row["listing_id"])), offer_address(row)) for row in members}
            if len(signatures) != 1:
                continue
            signature = next(iter(signatures))
            if None in signature:
                continue
            if signature in confirmed:
                target = groups[confirmed[signature]]
                evidence.append({"left": target[0]["listing_id"], "right": members[0]["listing_id"],
                                 "reason": "established_offer"})
                target.extend(groups.pop(group))
            else:
                confirmed[signature] = group
    return groups, evidence


def deduplicate(rows, previous_ids=None, *, address_history=None, allow_reposts=True):
    rows = [clean_record(row) for row in rows]
    if address_history is None:
        groups, evidence = legacy_groups(rows, previous_ids)
    else:
        # Candidate order stays stable when the input is paginated or replayed.
        rows.sort(key=lambda row: int(row["listing_id"]))
        groups, evidence = verified_groups(rows, previous_ids or {}, address_history, allow_reposts)
    properties = []
    for members in groups.values():
        def priority(row):
            complete = sum(row.get(field) not in (None, "") for field in
                           ("title", "living_area_m2", "plot_area_m2", "city",
                            "postal_code", "street", "house_number", "build_year"))
            return (complete, row.get("last_detail_success_at") or "", -int(row["listing_id"]))
        canonical = max(members, key=priority).copy()
        first_seen = [(seen, row["first_seen_at"]) for row in members
                      if (seen := _timestamp(row.get("first_seen_at")))]
        if first_seen:
            canonical["first_seen_at"] = min(first_seen)[1]
        canonical["group_id"] = min(int(row["listing_id"]) for row in members)
        canonical["duplicate_count"] = len(members) - 1
        canonical["sources"] = [{field: row.get(field) for field in
                                 ("listing_id", "provider", "source_id", "url")}
                                for row in members]
        properties.append(annotate_price_per_sqm(canonical))
    return {"listings": properties, "match_evidence": evidence,
            "source_count": len(rows), "unique_count": len(properties),
            "duplicate_count": len(rows) - len(properties)}


def split_current_and_history(rows):
    """Imported Fredy rows contribute to cohorts, never to active inventory KPIs."""
    return [row for row in rows if not row.get("manual_import")], rows


def removed_cohorts(previous, current, group, labels):
    """Find old Gold series that need a zero sample when dedup changes a cohort."""
    latest = {tuple(row[name] for name in labels) for row in current.get(group, [])}
    return [row for row in (previous or {}).get(group, [])
            if tuple(row[name] for name in labels) not in latest]


def summary(dataset, as_of=None):
    properties = dataset["listings"]
    now = _timestamp(as_of) if as_of else datetime.now(timezone.utc)
    if now is None:
        raise ValueError("as_of must be an ISO 8601 timestamp with timezone")
    priced = [row for row in properties if _number(row.get("price")) is not None]
    quality = [price_per_sqm_quality(row) for row in properties]
    per_sqm = [item["value_eur"] for item in quality if item["status"] == "plausible"]
    implausible_area = sum(0 < _number(row.get("living_area_m2")) < MIN_PRICE_PER_SQM_AREA_M2
                           for row in priced if _number(row.get("living_area_m2")) is not None)
    excluded = sum(item["status"] == "implausible" for item in quality)
    by_plz3 = defaultdict(list)
    by_month = defaultdict(list)
    by_quarter = defaultdict(list)
    by_plz3_quarter = defaultdict(list)
    by_plz3_month = defaultdict(list)
    by_region_month = defaultdict(list)
    by_region_quarter = defaultdict(list)
    asking_price_by_plz3_last_12m = defaultdict(list)
    recent_house_prices = []
    new_properties_24h = 0
    for row in properties:
        seen = _timestamp(row.get("first_seen_at"))
        if seen and now - timedelta(days=1) <= seen <= now:
            new_properties_24h += 1
        price = _number(row.get("price"))
        postal = str(row.get("postal_code") or "")
        plz3 = postal[:3] if re.fullmatch(r"\d{5}", postal) else None
        if seen and now - timedelta(days=365) <= seen <= now and price is not None and price > 0:
            if plz3:
                asking_price_by_plz3_last_12m[plz3].append(float(price))
            if row.get("property_type") in HOUSE_TYPES:
                recent_house_prices.append(float(price))
        ratio_quality = price_per_sqm_quality(row)
        if ratio_quality["status"] != "plausible":
            continue
        value = ratio_quality["value_eur"]
        if plz3:
            by_plz3[plz3].append(value)
        if seen:
            month = seen.strftime("%Y-%m")
            quarter = f"{seen.year}-Q{(seen.month - 1) // 3 + 1}"
            by_month[month].append(value)
            by_quarter[quarter].append(value)
            if plz3:
                by_plz3_quarter[(plz3, quarter)].append(value)
                by_plz3_month[(plz3, month)].append(value)
                for region, prefixes in REGION_POSTAL_PREFIXES.items():
                    if plz3 in prefixes:
                        by_region_month[(region, month)].append(value)
                        by_region_quarter[(region, quarter)].append(value)

    def grouped(groups, labels):
        return [{**dict(zip(labels, key if isinstance(key, tuple) else (key,))),
                 "count": len(values), "average_eur": float(mean(values)),
                 "median_eur": float(median(values))}
                for key, values in sorted(groups.items())]
    cities = Counter((row.get("city") or "Unknown").strip() for row in properties)
    providers = Counter(source.get("provider") or "Unknown" for row in properties
                        for source in row["sources"])
    match_reasons = Counter(edge["reason"] for edge in dataset["match_evidence"])
    return {
        "source_listings": dataset["source_count"],
        "unique_properties": dataset["unique_count"],
        "classified_properties": sum(row.get("property_type") is not None for row in properties),
        "classified_house_properties": sum(row.get("property_type") in HOUSE_TYPES for row in properties),
        "duplicate_listings": dataset["duplicate_count"],
        "duplicate_rate": dataset["duplicate_count"] / dataset["source_count"]
        if dataset["source_count"] else 0,
        "llm_quota_skipped_properties": dataset.get("llm_quota_skipped_properties", 0),
        "llm_budget_skipped_properties": dataset.get("llm_budget_skipped_properties", 0),
        "llm_time_skipped_properties": dataset.get("llm_time_skipped_properties", 0),
        "llm_cache_pending_properties": dataset.get("llm_cache_pending_properties", 0),
        "llm_eligible_properties": dataset.get("llm_eligible_properties", 0),
        "llm_cache_hits": dataset.get("llm_cache_hits", 0),
        "llm_successful_calls": dataset.get("llm_successful_calls", 0),
        "llm_failed_calls": dataset.get("llm_failed_calls", 0),
        "llm_completed_properties": dataset.get("llm_completed_properties", 0),
        "llm_accepted_fact_properties": dataset.get("llm_accepted_fact_properties", 0),
        "priced_properties": len(priced),
        "median_price_eur": float(median([_number(row["price"]) for row in priced])) if priced else None,
        "median_price_per_sqm_eur": float(median(per_sqm)) if per_sqm else None,
        "average_price_per_sqm_eur": float(mean(per_sqm)) if per_sqm else None,
        "price_per_sqm_implausible_area_properties": implausible_area,
        "price_per_sqm_excluded_properties": excluded,
        "new_properties_24h": new_properties_24h,
        "average_asking_house_price_last_12m_eur": float(mean(recent_house_prices)) if recent_house_prices else None,
        "asking_house_price_last_12m_properties": len(recent_house_prices),
        "average_asking_price_by_plz3_last_12m": grouped(asking_price_by_plz3_last_12m, ("plz3",)),
        "average_price_per_sqm_by_plz3": grouped(by_plz3, ("plz3",)),
        "average_price_per_sqm_by_month": grouped(by_month, ("month",)),
        "average_price_per_sqm_by_quarter": grouped(by_quarter, ("quarter",)),
        "average_price_per_sqm_by_plz3_quarter": grouped(by_plz3_quarter, ("plz3", "quarter")),
        "average_price_per_sqm_by_plz3_month": grouped(by_plz3_month, ("plz3", "month")),
        "price_per_sqm_by_region_month": grouped(by_region_month, ("region", "month")),
        "price_per_sqm_by_region_quarter": grouped(by_region_quarter, ("region", "quarter")),
        "by_city": [{"city": city, "count": count} for city, count in cities.most_common(10)],
        "sources_by_provider": [{"provider": provider, "count": count}
                                for provider, count in providers.most_common()],
        "matches_by_reason": dict(match_reasons),
    }
