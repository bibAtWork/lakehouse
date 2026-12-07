import importlib.util
from datetime import datetime
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

from test_dedup import dedup, row


spec = importlib.util.spec_from_file_location("offers", Path(__file__).resolve().parents[1] / "src/dagster/offers.py")
offers = importlib.util.module_from_spec(spec)
with patch.dict(sys.modules, {"lakehouse.dedup": dedup}):
    spec.loader.exec_module(offers)


AS_OF = datetime.fromisoformat("2026-12-07T04:00:00+00:00")


class OfferTests(unittest.TestCase):
    def test_given_established_full_address_and_area_when_prices_diverge_then_one_property_retains_both_offers(self):
        common = {"street": "Gartenstr.", "house_number": "12a", "living_area_m2": "120"}
        first = [row(4, **common), row(7, **common, provider="immowelt")]
        before = dedup.deduplicate(first)
        prior = offers.assign_property_ids(before, {})
        events = [{"observed_at": f"2026-12-0{day}T08:00:00+00:00", "price": price}
                  for day, price in [(1, "400000"), (2, "390000"), (3, "400000")]]
        now = [{**first[0], "price_history": events, "last_seen_at": "2026-12-06T08:00:00Z"},
               {**first[1], "price": "410000", "last_seen_at": "2026-12-05T08:00:00Z",
                "price_history": [{"observed_at": "2026-12-05T08:00:00Z", "price": "410000"}]}]
        self.assertEqual(dedup.deduplicate(now)["unique_count"], 2)
        dataset = dedup.deduplicate(now, prior)
        self.assertEqual(dataset["unique_count"], 1)
        self.assertEqual(dataset["match_evidence"][0]["reason"], "established_offer")
        self.assertEqual(offers.assign_property_ids(dataset, prior), prior)
        source_offers = offers.price_offers(dataset, now, AS_OF)
        self.assertEqual(source_offers["4"]["price_history"], events)
        self.assertEqual(source_offers["7"]["price_history"][0]["price"], "410000")
        self.assertEqual(dataset["listings"][0]["price"], "400000")
        self.assertEqual(dataset["listings"][0]["price_listing_id"], 4)

    def test_given_missing_house_number_when_price_diverges_then_only_anchor_retains_old_id(self):
        rows = [row(4), row(7, price="410000")]
        before = {"4": "property-4", "7": "property-4"}
        dataset = dedup.deduplicate(rows, before)
        self.assertEqual(offers.assign_property_ids(dataset, before),
                         {"4": "property-4", "7": "property-7"})

    def test_existing_property_id_survives_when_an_older_source_joins(self):
        dataset = dedup.deduplicate([row(4), row(7)])
        self.assertEqual(offers.assign_property_ids(dataset, {"7": "property-7"}),
                         {"4": "property-7", "7": "property-7"})

    def test_manual_snapshot_fallback_is_marked_and_live_offer_wins_the_price(self):
        rows = [row(4, manual_import=True), row(7, price_history=[
            {"observed_at": "2026-12-01T08:00:00Z", "price": "400000"}])]
        dataset = dedup.deduplicate(rows)
        offers.assign_property_ids(dataset, {})
        source_offers = offers.price_offers(dataset, rows, AS_OF)
        self.assertEqual(source_offers["4"]["price_history"][0]["source"], "bronze_snapshot")
        self.assertEqual(dataset["listings"][0]["price_listing_id"], 7)

    def test_replay_review_reports_split_postcodes_and_leaves_new_cross_price_pairs_for_review(self):
        rows = [row(4, street="Gartenstraße", house_number="12a"),
                row(7, street="Gartenstraße", house_number="12a", price="410000"),
                row(9, street="Gartenstraße", house_number="12a", postal_code="71112")]
        candidate = dedup.deduplicate(rows)
        published = {"listings": [{"sources": [{"listing_id": 4}, {"listing_id": 9}]}]}
        report = offers.offer_review(rows, candidate, candidate, published)
        self.assertTrue(report["published_largest_group"][0]["conflicting_postcodes"])
        self.assertEqual(report["published_largest_group"][0]["candidate_subgroups"], [1, 1])
        self.assertEqual(report["different_price_review_sample"], [["4", "7"]])

    def test_replay_compares_regional_median_and_cohort_size(self):
        rows = [row(4, postal_code="72764", first_seen_at="2026-12-06T08:00:00Z"),
                row(7, postal_code="72764", first_seen_at="2026-12-06T08:00:00Z", price="410000")]
        old = dedup.deduplicate(rows)
        new = dedup.deduplicate([rows[0], {**rows[1], "price": "400000"}])
        golds = []
        for dataset in (old, new):
            summary = dedup.summary(dataset, as_of=AS_OF.isoformat())
            golds.append({"summary": summary, "historical_summary": summary})
        changes = offers.compare_gold(*golds)
        self.assertEqual(changes["kpis"]["unique_properties"], {"before": 2, "after": 1})
        self.assertEqual(changes["regional_median_changes"][0]["region"], "Reutlingen")
        self.assertEqual(changes["regional_median_changes"][0]["after"]["count"], 1)
