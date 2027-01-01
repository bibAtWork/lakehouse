import importlib.util
import json
from pathlib import Path
import unittest


module_path = Path(__file__).resolve().parents[1] / "src" / "dagster" / "dedup.py"
spec = importlib.util.spec_from_file_location("dedup", module_path)
dedup = importlib.util.module_from_spec(spec)
spec.loader.exec_module(dedup)


def row(listing_id, **changes):
    result = {"listing_id": listing_id, "provider": "immoscout", "price": "400000.00",
              "title": "Haus am Park", "living_area_m2": "120", "plot_area_m2": "500",
              "city": "Waldenbuch", "postal_code": "71111", "build_year": 1990}
    result.update(changes)
    return result


REPOST_DESCRIPTION = (
    "Hinter dem Eingang liegt ein beheizbarer Windfang mit Garderobe. Die Küche hat einen separaten "
    "Vorratsraum, eine Arbeitsplatte aus Granit und Zugang zur überdachten Terrasse. Im Obergeschoss "
    "führen massive Eichenstufen zu zwei Schlafzimmern und zum Bad. Ein Teil des Kellers wurde im "
    "Jahr 2018 als Werkstatt ausgebaut und hat einen eigenen Ausgang in den Garten."
)


class DedupTests(unittest.TestCase):
    def test_portal_house_type_is_set_aside_from_silver_matching(self):
        row = dedup.decode_bronze_listings(json.dumps({"property_type": "single_family_house"}).encode())[0]
        self.assertEqual(row, {"portal_property_type": "single_family_house"})

    def test_portal_house_type_is_applied_under_silver_names(self):
        rows = [{"portal_property_type": kind} for kind in
                ("single_family_house", "villa", "multi_family_house", "apartment", "other", None)]
        self.assertEqual([row.get("property_type") for row in dedup.apply_portal_types(rows)],
                         ["detached_house", "detached_house", "multi_family_house", "apartment", None, None])

    def test_same_portal_reposts_form_one_group_with_independent_prices(self):
        ads = [
            row(1, title="Einfamilienhaus", description=REPOST_DESCRIPTION, living_area_m2=120,
                plot_area_m2=500, rooms=4, price=550000),
            row(2, title="Einfamilienhaus mit Garten", description=REPOST_DESCRIPTION.upper(),
                living_area_m2=121, plot_area_m2=501, rooms=5, price=560000),
            row(3, title="Einfamilienhaus", description="**" + REPOST_DESCRIPTION.replace(" ", " \n") + "**",
                living_area_m2=122, plot_area_m2=510, rooms=None, price=530000),
        ]
        result = dedup.deduplicate(ads[::-1], address_history={})
        self.assertEqual(result["unique_count"], 1)
        self.assertEqual(result["match_evidence"], [
            {"left": 1, "right": 2, "reason": "same_portal_repost"},
            {"left": 1, "right": 3, "reason": "same_portal_repost"},
        ])
        self.assertEqual(dedup.deduplicate(ads, address_history={}, allow_reposts=False)["unique_count"], 3)

    def test_repost_group_rejects_transitive_area_matches_and_project_templates(self):
        ads = [
            row(i, title="Einfamilienhaus", description=REPOST_DESCRIPTION, living_area_m2=area,
                plot_area_m2=plot, price=price)
            for i, area, plot, price in ((1, 120, 500, 530000), (2, 122, 510, 550000), (3, 124, 520, 560000))
        ]
        for last in ({**ads[2], "plot_area_m2": 505}, {**ads[2], "living_area_m2": 121}):
            with self.subTest(third=last):
                result = dedup.deduplicate([*ads[:2], last], address_history={})
                self.assertEqual(result["unique_count"], 3)
        project = [{**ad, "living_area_m2": 120, "plot_area_m2": 500} for ad in ads]
        project[2]["title"] = "Einfamilienhaus als Musterhaus"
        result = dedup.deduplicate(project, address_history={})
        self.assertEqual(result["unique_count"], 3)
        planned = [{**ad, "title": "Einfamilienhaus im Neubau",
                    "description": REPOST_DESCRIPTION + " Die Fertigstellung des Neubaus ist für 2027 geplant."}
                   for ad in project]
        self.assertEqual(dedup.deduplicate(planned, address_history={})["unique_count"], 3)

    def test_repost_rule_checks_addresses_year_description_and_type(self):
        left = row(1, title="Bungalow", description=REPOST_DESCRIPTION, street="Gartenweg", house_number="3")
        for changes in (
            {"street": "Wiesenweg", "house_number": "4"},
            {"build_year": 1991},
            {"plot_area_m2": None},
            {"postal_code": "71112"},
            {"description": REPOST_DESCRIPTION + " Neue Heizungsanlage"},
            {"title": "Eigentumswohnung"},
        ):
            with self.subTest(changes=changes):
                right = {**left, "listing_id": 2, "price": 510000, "house_number": None, **changes}
                self.assertEqual(dedup.deduplicate([left, right], address_history={})["unique_count"], 2)

    def test_house_fallback_matches_different_prices_at_the_two_percent_boundary(self):
        left = row(1, property_type="detached_house", price="595000")
        right = row(2, property_type="detached_house", provider="immowelt", price="610000",
                    living_area_m2="122.4", plot_area_m2="510")
        matched = dedup.deduplicate([right, left], address_history={})
        self.assertEqual(matched["match_evidence"], [{"left": 1, "right": 2, "reason": "house_areas"}])
        for field, outside in (("living_area_m2", "122.41"), ("plot_area_m2", "510.01")):
            with self.subTest(field=field):
                result = dedup.deduplicate([left, {**right, field: outside}], address_history={})
                self.assertEqual(result["unique_count"], 2)

    def test_house_fallback_rejects_multiple_candidates_and_conflicting_group_members(self):
        common = {"property_type": "detached_house"}
        first = row(1, **common, street="Gartenstr.", house_number="12")
        second = row(2, **common, street="Gartenstr.", house_number="14", provider="immowelt")
        third = row(3, **common, provider="kleinanzeigen")
        result = dedup.deduplicate([first, third, second], address_history={})
        self.assertEqual(result["unique_count"], 3)
        # Two compatible edges cannot bridge a group outside the area tolerance.
        pair = [{**first, "living_area_m2": "100"},
                {**first, "listing_id": 2, "living_area_m2": "102", "provider": "immowelt"}]
        third = {**third, "living_area_m2": "104.04"}
        result = dedup.deduplicate([*pair, third], address_history={})
        self.assertEqual(result["unique_count"], 2)
        self.assertEqual(result["match_evidence"][0]["reason"], "full_address_area")

    def test_same_address_requires_area_and_unit_only_for_apartments(self):
        first = row(1, street="Gartenstr.", house_number="12", property_type="apartment")
        second = {**first, "listing_id": 2, "price": "410000", "provider": "immowelt"}
        for left, right, expected in (
            (first, second, 2),
            ({**first, "unit_number": "A"}, {**second, "unit_number": "B"}, 2),
            ({**first, "unit_number": "A"}, {**second, "unit_number": "a"}, 1),
            ({**first, "property_type": "detached_house"}, {**second, "property_type": "detached_house"}, 1),
            ({**first, "property_type": "detached_house"},
             {**second, "property_type": "detached_house", "living_area_m2": "123"}, 2),
        ):
            with self.subTest(first=left, second=right):
                self.assertEqual(dedup.deduplicate([left, right], address_history={})["unique_count"], expected)

    def test_reuses_only_consistent_old_address_for_the_same_listing_without_exporting_it(self):
        older = row(1, street="Gartenstr.", house_number="12", property_type="detached_house")
        current = row(1, price="470000", property_type="detached_house", plot_area_m2=None)
        other = row(2, street="Gartenstraße", house_number="12", price="480000", property_type="detached_house")
        history = dedup.record_full_addresses([older], {})
        self.assertEqual(dedup.matching_address(current, history)[3], "12")
        matched = dedup.deduplicate([current, other], address_history=history)
        self.assertEqual(matched["match_evidence"][0]["reason"], "full_address_area")
        self.assertIsNone(dedup.deduplicate([current], address_history=history)["listings"][0].get("house_number"))
        self.assertIsNone(dedup.matching_address({**current, "listing_id": 3}, history)[3])
        self.assertIsNone(dedup.matching_address({**current, "postal_code": "71112"}, history)[3])
        self.assertIsNone(dedup.matching_address({**current, "street": "Wiesenweg"}, history)[3])
        dedup.record_full_addresses([{**older, "house_number": "14"}], history)
        self.assertIsNone(dedup.matching_address(current, history)[3])

    def test_bronze_ndjson_preserves_unicode_line_breaks_in_descriptions(self):
        rows = [row("first", description="Angebot\u0085zum\u2028Haus\u2029mit\nGarten"), row("second")]
        payload = "".join(json.dumps(item, ensure_ascii=False) + "\n" for item in rows).encode("utf-8")
        self.assertEqual(dedup.decode_bronze_listings(payload), rows)

    def test_manual_house_title_contributes_without_classifying_apartments(self):
        rows = [
            row(1, title="Einfamilienhaus mit Garten", manual_import=True, price="300000",
                first_seen_at="2026-02-01T00:00:00Z"),
            row(2, title="Wohnung im Haus", manual_import=True, price="200000",
                first_seen_at="2026-03-01T00:00:00Z"),
            row(3, title="Reihenhaus", manual_import=False, price="600000",
                first_seen_at="2026-10-01T00:00:00Z"),
            row(4, title="Unklarer Altbestand", manual_import=True, price="900000",
                first_seen_at="2026-04-01T00:00:00Z"),
        ]
        active, history = dedup.split_current_and_history(rows)
        historical = dedup.deduplicate(history)
        historical["listings"] = [dedup.classify_title_property_type(item)
                                  for item in historical["listings"]]
        result = dedup.summary(historical, as_of="2026-10-25T00:00:00Z")
        self.assertEqual(result["asking_house_price_last_12m_properties"], 2)
        self.assertEqual(result["average_asking_house_price_last_12m_eur"], 450000)
        self.assertEqual(len(active), 1)
        self.assertEqual(next(item for item in historical["listings"]
                              if item["title"] == "Unklarer Altbestand").get("property_type"), None)

    def test_historical_cohort_median_resists_small_area_outlier(self):
        rows = [
            row(1, price="400000", living_area_m2="100", city="A",
                first_seen_at="2026-02-01T10:00:00Z"),
            row(2, price="500000", living_area_m2="100", city="B",
                first_seen_at="2026-02-02T10:00:00Z"),
            row(3, price="900000", living_area_m2="10", city="C",
                first_seen_at="2026-02-03T10:00:00Z"),
        ]
        result = dedup.summary(dedup.deduplicate(rows), as_of="2026-10-25T00:00:00Z")
        self.assertEqual(result["average_price_per_sqm_by_month"], [
            {"month": "2026-02", "count": 2, "average_eur": 4500,
             "median_eur": 4500},
        ])
        self.assertEqual(result["average_price_per_sqm_by_quarter"][0]["median_eur"], 4500)

    def test_silver_keeps_source_values_and_marks_implausible_ratios(self):
        rows = [
            row(1, title="Ordinary", price="400000", living_area_m2="100"),
            row(2, title="Tiny", price="300000", living_area_m2="10"),
            row(3, title="High ratio", price="2500000", living_area_m2="100"),
            row(4, title="Low ratio", price="30000", living_area_m2="100"),
            row(5, title="No area", city="Stuttgart", price="300000", living_area_m2=None),
        ]
        dataset = dedup.deduplicate(rows)
        properties = {item["title"]: item for item in dataset["listings"]}
        self.assertEqual(len(properties), 5)
        self.assertEqual(properties["Tiny"]["price"], "300000")
        self.assertEqual(properties["Tiny"]["living_area_m2"], "10")
        self.assertEqual(properties["Tiny"]["price_per_sqm_quality"]["reason"], "living_area_below_20_m2")
        self.assertEqual(properties["High ratio"]["price_per_sqm_quality"]["reason"], "above_20000_eur")
        self.assertEqual(properties["Low ratio"]["price_per_sqm_quality"]["reason"], "below_500_eur")
        self.assertEqual(properties["No area"]["price_per_sqm_quality"]["status"], "insufficient_data")
        self.assertEqual(properties["Ordinary"]["price_per_sqm_quality"]["status"], "plausible")
        result = dedup.summary(dataset)
        self.assertEqual(result["average_price_per_sqm_eur"], 4000)
        self.assertEqual(result["price_per_sqm_excluded_properties"], 3)

    def test_given_manual_history_when_summarizing_then_current_inventory_stays_current(self):
        archive = row(1, first_seen_at="2026-01-02T10:00:00Z", manual_import=True,
                      price="300000", living_area_m2="100")
        current = row(2, first_seen_at="2026-10-19T10:00:00Z", manual_import=False,
                      title="Another", price="600000", living_area_m2="100")
        active, history = dedup.split_current_and_history([archive, current])
        current_kpis = dedup.summary(dedup.deduplicate(active))
        self.assertEqual((current_kpis["source_listings"], current_kpis["unique_properties"]),
                         (1, 1))
        cohorts = dedup.summary(dedup.deduplicate(history))
        self.assertEqual((cohorts["source_listings"], cohorts["unique_properties"]), (2, 2))
        self.assertEqual(cohorts["average_price_per_sqm_eur"], 4500)
        self.assertEqual([part["month"] for part in cohorts["average_price_per_sqm_by_month"]],
                         ["2026-01", "2026-10"])

    def test_given_a_cohort_disappears_when_gold_refreshes_then_it_gets_a_zero_sample(self):
        previous = {"average_price_per_sqm_by_plz3_quarter": [
            {"plz3": "751", "quarter": "2026-Q4", "average_eur": 4957},
            {"plz3": "727", "quarter": "2026-Q4", "average_eur": 3900},
        ]}
        current = {"average_price_per_sqm_by_plz3_quarter": [
            {"plz3": "727", "quarter": "2026-Q4", "average_eur": 4000},
        ]}
        self.assertEqual(dedup.removed_cohorts(previous, current,
            "average_price_per_sqm_by_plz3_quarter", ("plz3", "quarter")),
            [previous["average_price_per_sqm_by_plz3_quarter"][0]])

    def test_full_logical_address_and_exact_price(self):
        left = row(1, street="Hauptstraße", house_number="12 A", title=None)
        right = row(2, street="Hauptstrasse", house_number="12a", title=None,
                    living_area_m2=None, plot_area_m2=None, build_year=None)
        self.assertEqual(dedup.match_reason(left, right), "address")
        self.assertIsNone(dedup.match_reason(left, {**right, "price": "399999"}))
        self.assertEqual(dedup.match_reason(
            row(3, city="Düsseldorf", street="Hauptstr.", house_number="12"),
            row(4, city="Duesseldorf", street="Hauptstraße", house_number="12")),
            "address")

    def test_three_populated_attributes_and_location_conflicts(self):
        self.assertEqual(dedup.match_reason(row(1), row(2, title="Other", plot_area_m2=None)),
                         "attributes")
        self.assertIsNone(dedup.match_reason(row(1), row(2, title="Other", plot_area_m2=None,
                                                 build_year=None)))
        self.assertIsNone(dedup.match_reason(row(1), row(2, title="Other", plot_area_m2=None,
                                                 city="Berlin", postal_code="10115")))

    def test_normalized_location_matches_without_rewriting_the_source_address(self):
        left = row(1, city="Baden-Württemberg - Haigerloch", postal_code="72401",
                   street="Gartenstr.", house_number="12 A")
        right = row(2, city="Haigerloch", postal_code="DE-72401", title="Other",
                    street="Gartenstraße", house_number="12a", living_area_m2=None,
                    plot_area_m2=None, build_year=None)
        result = dedup.deduplicate([left, right])
        self.assertEqual(result["duplicate_count"], 1)
        self.assertEqual(result["match_evidence"][0]["reason"], "address")
        self.assertEqual(result["listings"][0]["city"], "Baden-Württemberg - Haigerloch")

    def test_explicit_postcode_and_house_suffix_conflicts_veto_other_exact_matches(self):
        left = row(1, street="Gartenstr.", house_number="12 A", postal_code="72764")
        for right in (
            row(2, street="Gartenstraße", house_number="12a", postal_code="72766"),
            row(3, street="Gartenstraße", house_number="12b", postal_code="72764"),
            row(4, street=None, house_number=None, postal_code="72766"),
        ):
            with self.subTest(listing_id=right["listing_id"]):
                self.assertIsNone(dedup.match_reason(left, right))
                self.assertEqual(dedup.deduplicate([left, right])["duplicate_count"], 0)

    def test_a_postcode_conflict_does_not_hide_a_later_valid_address_match(self):
        rows = [row(i, street="Gartenstr.", house_number="12a", postal_code=postal,
                    title=f"Title {i}", living_area_m2=None, plot_area_m2=None, build_year=None)
                for i, postal in enumerate(("72764", "72766", "72766"), 1)]
        result = dedup.deduplicate(rows)
        self.assertEqual(result["duplicate_count"], 1)
        self.assertEqual(result["match_evidence"], [{"left": 2, "right": 3, "reason": "address"}])

    def test_full_address_can_fill_missing_components_with_a_state_prefixed_city(self):
        raw = row(1, city="Sachsen – Dresden", postal_code="PLZ 01067", street=None,
                  house_number=None, address_text="Gartenstraße 12 a, 01067 Dresden")
        right = row(2, city="Dresden", postal_code="01067", street="Gartenstr.",
                    house_number="12a", title=None, living_area_m2=None,
                    plot_area_m2=None, build_year=None)
        self.assertEqual(dedup.deduplicate([raw, right])["match_evidence"][0]["reason"], "address")
        self.assertEqual(dedup.clean_record(raw)["postal_code"], "PLZ 01067")

    def test_transitive_groups_and_gold_kpis(self):
        rows = [row(1, street="Hauptstr.", house_number="3", build_year=None),
                row(2, street="Hauptstr.", house_number="3", title="Other", plot_area_m2=None),
                row(3, street=None, house_number=None, title="Other", plot_area_m2=None),
                row(4, price="450000")]
        result = dedup.deduplicate(rows)
        self.assertEqual((result["source_count"], result["unique_count"],
                          result["duplicate_count"]), (4, 2, 2))
        self.assertEqual(len(next(item for item in result["listings"]
                                  if item["group_id"] == 1)["sources"]), 3)
        self.assertEqual(dedup.summary(result)["median_price_eur"], 425000)
        result["llm_quota_skipped_properties"] = 2
        self.assertEqual(dedup.summary(result)["llm_quota_skipped_properties"], 2)
        result["llm_successful_calls"] = 3
        result["llm_failed_calls"] = 1
        self.assertEqual((dedup.summary(result)["llm_successful_calls"],
                          dedup.summary(result)["llm_failed_calls"]), (3, 1))

    def test_missing_price_does_not_merge(self):
        result = dedup.deduplicate([row(1, price=None), row(2, price=None)])
        self.assertEqual(result["unique_count"], 2)

    def test_silver_extracts_only_consistent_complete_addresses(self):
        raw = row(1, city="Berlin", postal_code="12247", street=None, house_number=None,
                  address_text="Brucknerstraße 49, 12247 Berlin, Lankwitz (Steglitz)")
        cleaned = dedup.clean_record(raw)
        self.assertEqual((cleaned["street"], cleaned["house_number"]),
                         ("Brucknerstraße", "49"))
        self.assertIsNone(dedup.clean_record({**raw, "postal_code": "10115"})["street"])
        self.assertIsNone(dedup.clean_record({**raw, "address_text": "12247 Berlin"})["street"])
        other = row(2, city="Berlin", postal_code="12247", street="Brucknerstr.",
                    house_number="49", title="Other", living_area_m2=None,
                    plot_area_m2=None, build_year=None)
        self.assertEqual(dedup.deduplicate([raw, other])["unique_count"], 1)

    def test_metabase_style_price_and_release_cohorts_use_unique_properties(self):
        rows = [
            row(1, price="300000", living_area_m2="100", postal_code="72764",
                first_seen_at="2026-09-10T10:00:00Z"),
            row(2, price="300000", living_area_m2="100", postal_code="72764",
                first_seen_at="2026-10-19T10:00:00Z", provider="sparkasse"),
            row(3, price="600000", living_area_m2="100", postal_code="72070",
                title="Other", city="Tübingen", first_seen_at="2026-10-19T12:00:00Z"),
            row(4, price="1820000", living_area_m2="1", postal_code="72764",
                title="Bad area", first_seen_at="2026-10-19T13:00:00Z"),
        ]
        dataset = dedup.deduplicate(rows)
        self.assertEqual(dataset["unique_count"], 3)
        self.assertEqual(next(p for p in dataset["listings"] if p["group_id"] == 1)
                         ["first_seen_at"], "2026-09-10T10:00:00Z")
        result = dedup.summary(dataset, as_of="2026-10-20T04:00:00Z")
        self.assertEqual(result["average_price_per_sqm_eur"], 4500)
        self.assertEqual(result["new_properties_24h"], 2)
        self.assertEqual(result["price_per_sqm_implausible_area_properties"], 1)
        self.assertEqual(result["average_price_per_sqm_by_plz3"], [
            {"plz3": "720", "count": 1, "average_eur": 6000, "median_eur": 6000},
            {"plz3": "727", "count": 1, "average_eur": 3000, "median_eur": 3000},
        ])
        self.assertEqual(result["average_price_per_sqm_by_month"], [
            {"month": "2026-09", "count": 1, "average_eur": 3000, "median_eur": 3000},
            {"month": "2026-10", "count": 1, "average_eur": 6000, "median_eur": 6000},
        ])
        self.assertEqual(result["average_price_per_sqm_by_quarter"], [
            {"quarter": "2026-Q3", "count": 1, "average_eur": 3000, "median_eur": 3000},
            {"quarter": "2026-Q4", "count": 1, "average_eur": 6000, "median_eur": 6000},
        ])
        self.assertEqual(result["average_price_per_sqm_by_plz3_quarter"], [
            {"plz3": "720", "quarter": "2026-Q4", "count": 1, "average_eur": 6000, "median_eur": 6000},
            {"plz3": "727", "quarter": "2026-Q3", "count": 1, "average_eur": 3000, "median_eur": 3000},
        ])
        self.assertEqual(result["average_price_per_sqm_by_plz3_month"][0]["month"], "2026-10")

    def test_recent_house_price_excludes_apartments_and_old_listings(self):
        rows = [
            row(1, title="Detached", property_type="detached_house", price="400000",
                first_seen_at="2026-10-01T00:00:00Z"),
            row(2, title="Apartment", property_type="apartment", price="200000",
                first_seen_at="2026-10-01T00:00:00Z"),
            row(3, title="Old house", property_type="detached_house", price="900000",
                first_seen_at="2025-01-01T00:00:00Z"),
        ]
        result = dedup.summary(dedup.deduplicate(rows), as_of="2026-10-25T00:00:00Z")
        self.assertEqual(result["average_asking_house_price_last_12m_eur"], 400000)
        self.assertEqual(result["asking_house_price_last_12m_properties"], 1)
        self.assertEqual(result["classified_properties"], 3)
        self.assertEqual(result["classified_house_properties"], 2)
        self.assertEqual(result["average_asking_price_by_plz3_last_12m"][0]["count"], 2)

    def test_monthly_median_uses_deduplicated_properties(self):
        rows = [
            row(1, price="100000", living_area_m2="100", first_seen_at="2026-10-01T00:00:00Z"),
            row(2, price="100000", living_area_m2="100", first_seen_at="2026-10-02T00:00:00Z",
                provider="sparkasse"),
            row(3, title="Second", price="200000", living_area_m2="100",
                first_seen_at="2026-10-03T00:00:00Z"),
            row(4, title="Third", price="900000", living_area_m2="100",
                first_seen_at="2026-10-04T00:00:00Z"),
        ]
        result = dedup.summary(dedup.deduplicate(rows), as_of="2026-10-25T00:00:00Z")
        monthly = result["average_price_per_sqm_by_month"][0]
        self.assertEqual((monthly["count"], monthly["median_eur"]), (3, 2000))
        self.assertEqual(result["average_price_per_sqm_by_plz3_month"][0]["median_eur"], 2000)

    def test_postal_region_baskets_use_one_property_per_listing_group(self):
        rows = [
            row(1, postal_code="72764", price="300000", living_area_m2="100",
                first_seen_at="2026-10-01T00:00:00Z"),
            row(2, postal_code="72070", title="Tübingen", price="500000",
                living_area_m2="100", first_seen_at="2026-10-02T00:00:00Z"),
            row(3, postal_code="71034", title="Böblingen", price="700000",
                living_area_m2="100", first_seen_at="2026-10-03T00:00:00Z"),
        ]
        result = dedup.summary(dedup.deduplicate(rows), as_of="2026-10-25T00:00:00Z")
        baskets = {item["region"]: item for item in result["price_per_sqm_by_region_month"]}
        self.assertEqual(baskets["Reutlingen"]["median_eur"], 3000)
        self.assertEqual(baskets["Tübingen"]["median_eur"], 5000)
        self.assertEqual(baskets["Stuttgarter Speckgürtel"]["median_eur"], 7000)
        self.assertEqual(len(result["price_per_sqm_by_region_quarter"]), 3)


if __name__ == "__main__":
    unittest.main()
