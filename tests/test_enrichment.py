import importlib.util
import io
import json
from datetime import datetime, timezone
from pathlib import Path
import unittest
from unittest.mock import patch
from urllib.error import HTTPError


module_path = Path(__file__).resolve().parents[1] / "src" / "dagster" / "enrichment.py"
spec = importlib.util.spec_from_file_location("enrichment", module_path)
enrichment = importlib.util.module_from_spec(spec)
spec.loader.exec_module(enrichment)


DESCRIPTION = (
    "Objektadresse: Hauptstraße 4, 12345 Berlin. "
    "Dieses Einfamilienhaus hat Baujahr: 1998, Wohnfläche: 120 m², "
    "Grundstücksfläche: 450 m² und 5 Zimmer. Energieklasse: C. "
    "Endenergieverbrauch: 98,5 kWh/(m² a). Primärer Energieträger: Gas."
)


def fact(field, value, quote):
    return {"field": field, "value": value, "quote": quote}


class MemoryS3:
    def __init__(self):
        self.objects = {}

    def get_object(self, Bucket, Key, Range=None):
        from io import BytesIO
        data = self.objects[(Bucket, Key)]
        if Range:
            start, end = map(int, Range[6:].split("-"))
            data = data[start:end+1]
        return {"Body": BytesIO(data)}

    def put_object(self, Bucket, Key, Body, ContentType):
        self.objects[(Bucket, Key)] = Body


class EnrichmentTests(unittest.TestCase):
    def test_cache_only_silver_applies_completed_results_without_calling_gemini(self):
        s3 = MemoryS3()
        row = {"description": "Baujahr: 2001"}
        calls = []
        silver = enrichment.PropertyEnricher(
            s3, "bucket", api_key="", cache_only=True,
            model_call=lambda *_: calls.append(True),
        )
        self.assertEqual(silver.enrich(row), row)
        self.assertEqual(silver.cache_pending, 1)
        llm = enrichment.PropertyEnricher(
            s3, "bucket", api_key="test",
            model_call=lambda *_: {"facts": [fact("build_year", "2001", "Baujahr: 2001")]},
        )
        llm.enrich(row)
        refreshed_silver = enrichment.PropertyEnricher(
            s3, "bucket", api_key="", cache_only=True,
            model_call=lambda *_: calls.append(True),
        )
        result = refreshed_silver.enrich(row)
        self.assertEqual(result["build_year"], 2001)
        self.assertEqual(result["llm_enrichment"]["status"], "completed")
        self.assertEqual(refreshed_silver.cache_hits, 1)
        self.assertEqual(calls, [])

    def test_quota_exhaustion_keeps_silver_available_and_reuses_cached_facts(self):
        s3 = MemoryS3()
        cached_row = {"description": DESCRIPTION, "last_detail_success_at": "2026-10-19T17:00:00Z"}
        enrichment.PropertyEnricher(
            s3, "bucket", api_key="test",
            model_call=lambda *_: {"facts": [fact("build_year", "1998", "Baujahr: 1998")]},
        ).enrich(cached_row)
        calls = []

        def quota_call(*args):
            calls.append(args)
            raise enrichment.GeminiQuotaExceeded("Gemini property extraction failed (HTTP 429)")

        enricher = enrichment.PropertyEnricher(s3, "bucket", api_key="test", model_call=quota_call)
        first = {"description": "Baujahr: 2001", "last_detail_success_at": "2026-10-20T04:00:00Z"}
        second = {"description": "Baujahr: 2002", "last_detail_success_at": "2026-10-20T04:00:00Z"}
        self.assertEqual(enricher.enrich(first), first)
        self.assertEqual(enricher.enrich(second), second)
        self.assertEqual(enricher.enrich(cached_row)["build_year"], 1998)
        self.assertEqual(len(calls), 1)
        self.assertEqual(enricher.quota_skipped, 2)
        self.assertEqual(enricher.new_calls, 1)
        retry = enrichment.PropertyEnricher(s3, "bucket", api_key="test",
            model_call=lambda *_: {"facts": [fact("build_year", "2001", "Baujahr: 2001")]})
        self.assertEqual(retry.enrich(first)["build_year"], 2001)
        self.assertEqual(retry.successful_calls, 1)

    def test_http_429_has_a_distinct_error_after_bounded_retries(self):
        errors = [HTTPError("https://example.test", 429, "quota", {}, None) for _ in range(4)]
        with patch.object(enrichment, "urlopen", side_effect=errors), patch.object(enrichment.time, "sleep") as sleep:
            with self.assertRaises(enrichment.GeminiQuotaExceeded):
                enrichment._gemini_facts("description", "test-key", "gemini-3.5-flash-lite")
        self.assertEqual(sleep.call_count, 3)

    def test_explicit_values_require_verbatim_evidence_and_units(self):
        payload = {"facts": [
            fact("property_type", "detached_house", "Einfamilienhaus"),
            fact("build_year", "1998", "Baujahr: 1998"),
            fact("living_area_m2", "120", "Wohnfläche: 120 m²"),
            fact("plot_area_m2", "450", "Grundstücksfläche: 450 m²"),
            fact("rooms", "5", "5 Zimmer"),
            fact("energy_class", "C", "Energieklasse: C"),
            fact("end_energy_consumption_kwh_m2a", "98.5",
                 "Endenergieverbrauch: 98,5 kWh/(m² a)"),
            fact("primary_energy_carrier", "Gas", "Primärer Energieträger: Gas"),
            fact("street", "Hauptstraße", "Objektadresse: Hauptstraße 4, 12345 Berlin"),
            fact("house_number", "4", "Objektadresse: Hauptstraße 4, 12345 Berlin"),
            fact("postal_code", "12345", "Objektadresse: Hauptstraße 4, 12345 Berlin"),
            fact("city", "Berlin", "Objektadresse: Hauptstraße 4, 12345 Berlin"),
            fact("build_year", "2025", "Baujahr: 2025"),  # fabricated quote
        ]}
        values = enrichment.validated_facts(DESCRIPTION, payload)
        self.assertEqual(values["build_year"]["value"], 1998)
        self.assertEqual(values["end_energy_consumption_kwh_m2a"]["value"], 98.5)
        self.assertEqual(values["property_type"]["value"], "detached_house")
        self.assertEqual(values["street"]["value"], "Hauptstraße")
        self.assertEqual(len(values), 12)

    def test_ambiguous_or_inferred_facts_remain_unknown(self):
        text = ("Baujahr: 1980. Baujahr: 1990. Heizkosten: 100 kWh. "
                "Endenergieverbrauch: 100 kWh/m². "
                "Primärer Energieträger: Gas und Öl. Vor der Wohnung steht ein Haus.")
        values = enrichment.validated_facts(text, {"facts": [
            fact("build_year", "1980", "Baujahr: 1980"),
            fact("build_year", "1990", "Baujahr: 1990"),
            fact("end_energy_consumption_kwh_m2a", "100", "Heizkosten: 100 kWh"),
            fact("end_energy_consumption_kwh_m2a", "100", "Endenergieverbrauch: 100 kWh/m²"),
            fact("primary_energy_carrier", "Gas", "Primärer Energieträger: Gas und Öl"),
            fact("property_type", "detached_house", "Wohnung"),
            fact("street", "Hauptstraße", "Vor der Wohnung steht ein Haus"),
        ]})
        self.assertEqual(values, {})

    def test_source_fields_win_and_cache_avoids_repeat_model_calls(self):
        s3 = MemoryS3()
        calls = []

        def model_call(description, key, model):
            calls.append((description, model))
            return {"facts": [fact("build_year", "1998", "Baujahr: 1998"),
                              fact("property_type", "detached_house", "Einfamilienhaus")]}

        enricher = enrichment.PropertyEnricher(s3, "lakehouse-data", api_key="test-key",
                                               model_call=model_call)
        row = {"description": DESCRIPTION, "last_detail_success_at": "2026-10-19T17:00:00Z",
               "build_year": 1999}
        first = enricher.enrich(row)
        second = enricher.enrich(row)
        self.assertEqual(first["build_year"], 1999)
        self.assertEqual(first["property_type"], "detached_house")
        self.assertNotIn("build_year", first["llm_evidence"]["quotes"])
        self.assertEqual(first, second)
        self.assertEqual(len(calls), 1)
        self.assertEqual(enricher.new_calls, 1)

    def test_missing_key_fails_but_budget_skips_uncached_descriptions(self):
        s3 = MemoryS3()
        without_key = enrichment.PropertyEnricher(s3, "bucket", api_key="", model_call=lambda *_: {})
        with self.assertRaisesRegex(RuntimeError, "GEMINI_API_KEY"):
            without_key.enrich({"description": DESCRIPTION, "last_detail_success_at": "2026-10-19T17:00:00Z"})
        calls = []
        limited = enrichment.PropertyEnricher(s3, "bucket", api_key="test", max_new_calls=0,
                                              model_call=lambda *_: calls.append(True))
        row = {"description": DESCRIPTION, "last_detail_success_at": "2026-10-19T17:00:00Z"}
        self.assertEqual(limited.enrich(row), row)
        self.assertEqual(limited.budget_skipped, 1)
        self.assertEqual(calls, [])

    def test_wall_clock_budget_bounds_daily_enrichment_latency(self):
        calls = []
        enricher = enrichment.PropertyEnricher(
            MemoryS3(), "bucket", api_key="test", max_elapsed_seconds=0,
            model_call=lambda *_: calls.append(True),
        )
        row = {"description": DESCRIPTION, "last_detail_success_at": "2026-10-19T17:00:00Z"}
        self.assertEqual(enricher.enrich(row), row)
        self.assertEqual(enricher.time_skipped, 1)
        self.assertEqual(calls, [])

    def test_any_description_is_enriched_once_even_without_detail_fetch(self):
        calls = []

        def model_call(description, *_):
            calls.append(description)
            return {"facts": [fact("build_year", "2001", "Baujahr: 2001")]}

        enricher = enrichment.PropertyEnricher(MemoryS3(), "bucket", api_key="test",
                                               model_call=model_call)
        row = {"description": "Baujahr: 2001", "last_detail_success_at": None}
        first = enricher.enrich(row)
        second = enricher.enrich(row)
        self.assertEqual(first["build_year"], 2001)
        self.assertEqual(second["build_year"], 2001)
        self.assertEqual(first["llm_enrichment"]["status"], "completed")
        self.assertEqual(calls, ["Baujahr: 2001"])
        self.assertEqual(enricher.enrich(first), first)
        self.assertEqual(calls, ["Baujahr: 2001"])

    def test_changed_description_is_enriched_again(self):
        calls = []

        def model_call(description, *_):
            calls.append(description)
            year = description.split(": ")[1]
            return {"facts": [fact("build_year", year, description)]}

        enricher = enrichment.PropertyEnricher(MemoryS3(), "bucket", api_key="test",
                                               model_call=model_call)
        first = enricher.enrich({"description": "Baujahr: 2001"})
        second = enricher.enrich({"description": "Baujahr: 2002"})
        self.assertEqual((first["build_year"], second["build_year"]), (2001, 2002))
        self.assertEqual(len(calls), 2)

    def test_failed_call_is_retryable_in_the_next_run(self):
        s3 = MemoryS3()
        row = {"description": "Baujahr: 2001"}

        def fail(*_):
            raise RuntimeError("Gemini unavailable")

        first = enrichment.PropertyEnricher(s3, "bucket", api_key="test", model_call=fail)
        self.assertEqual(first.enrich(row), row)
        self.assertEqual(first.failed_calls, 1)
        self.assertEqual(s3.objects, {})
        second = enrichment.PropertyEnricher(s3, "bucket", api_key="test",
            model_call=lambda *_: {"facts": [fact("build_year", "2001", "Baujahr: 2001")]})
        self.assertEqual(second.enrich(row)["build_year"], 2001)
        self.assertEqual(second.successful_calls, 1)

    def test_successful_empty_result_is_cached(self):
        calls = []

        def model_call(*_):
            calls.append(True)
            return {"facts": []}

        enricher = enrichment.PropertyEnricher(MemoryS3(), "bucket", api_key="test",
                                               model_call=model_call)
        row = {"description": "No explicit property facts"}
        result = enricher.enrich(row)
        self.assertEqual(result["llm_enrichment"]["status"], "completed")
        self.assertEqual(result["llm_enrichment"]["accepted_fields"], 0)
        self.assertEqual(enricher.enrich(row), result)
        self.assertEqual(len(calls), 1)


class PendingBatchTests(unittest.TestCase):
    def setUp(self):
        self.store = MemoryS3()
        self.calls = []

    def worker(self, call=None):
        def model(text, *_):
            self.calls.append(text)
            return {"facts": []}
        return enrichment.PropertyEnricher(self.store, "bucket", api_key="test", model_call=call or model)

    def publish(self, descriptions):
        return enrichment.publish_pending(self.worker(), ({"description": t} for t in descriptions))

    def quota(self, name, delay="12.5s"):
        details = [{"@type": "type.googleapis.com/google.rpc.QuotaFailure",
                    "violations": [{"quotaId": name}]},
                   {"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": delay}]
        error = HTTPError("https://example.test", 429, "quota", {},
                          io.BytesIO(json.dumps({"error": {"details": details}}).encode()))
        self.addCleanup(error.close)
        return error

    def test_daily_pause_survives_silver_and_resets_at_pacific_midnight(self):
        for month, hour in [(7, 7), (12, 8)]:
            reset = datetime(2026, month, 5, hour, tzinfo=timezone.utc).timestamp()
            self.publish(["one"])
            worker = enrichment.PropertyEnricher(self.store, "bucket", api_key="test")
            with patch.object(enrichment.time, "time", return_value=reset - 300), patch.object(
                    enrichment, "urlopen", side_effect=self.quota("GenerateRequestsPerDay")) as send:
                enrichment.process_batch(worker)
                self.assertEqual(send.call_count, 1)
                self.assertEqual(worker.pacer.pause_until, reset)
                self.publish(["one", "two"])
                self.assertEqual(enrichment.process_batch(self.worker()), 1)
                self.assertFalse(self.calls)
            with patch.object(enrichment.time, "time", return_value=reset):
                self.assertEqual(enrichment.process_batch(self.worker()), 0)
                self.assertEqual(self.calls, ["one", "two"])
                self.calls.clear()
            self.store = MemoryS3()

    def test_spacing_retry_delay_fallback_and_deadline(self):
        with patch.object(enrichment.time, "monotonic", return_value=0), patch.object(
                enrichment.time, "sleep") as sleep:
            pacer = enrichment.GeminiPacer(80)
            pacer.begin()
            pacer.begin()
            sleep.assert_called_with(5)
            pacer.throttle(self.quota("TokensPerMinute"), False)
            pacer.begin()
            sleep.assert_called_with(12.5)
            pacer.throttle(self.quota("RequestsPerMinute", "invalid"), False)
            pacer.begin()
            sleep.assert_called_with(60)
            with self.assertRaises(enrichment.GeminiQuotaExceeded):
                pacer.throttle(self.quota("RequestsPerMinute", "90s"), False)

    def test_backoff_boundary_is_independent_of_batch_deadline(self):
        with patch.object(enrichment.time, "monotonic", return_value=0), patch.object(
                enrichment.time, "sleep") as sleep:
            pacer = enrichment.GeminiPacer(600)
            pacer.throttle(self.quota("RequestsPerMinute", "300s"), False)
            pacer.begin()
            sleep.assert_called_once_with(300)

    def test_long_provider_delay_defers_batch_without_sleep_or_early_retry(self):
        self.publish(["pending"])
        error = self.quota("RequestsPerMinute", "12s")
        error.headers["Retry-After"] = "301"
        worker = enrichment.PropertyEnricher(self.store, "bucket", api_key="test")
        with patch.object(enrichment.time, "time", return_value=1000), patch.object(
                enrichment.time, "sleep") as sleep, patch.object(
                enrichment, "urlopen", side_effect=[error]) as send:
            self.assertEqual(enrichment.process_batch(worker), 1)
            sleep.assert_not_called()
            self.assertEqual(send.call_count, 1)
            self.assertEqual(worker.pacer.pause_until, 1301)
        with patch.object(enrichment.time, "time", return_value=1300):
            self.assertEqual(enrichment.process_batch(self.worker()), 1)
            self.assertFalse(self.calls)
        with patch.object(enrichment.time, "time", return_value=1301):
            self.assertEqual(enrichment.process_batch(self.worker()), 0)
            self.assertEqual(self.calls, ["pending"])

    def test_window_excludes_cleanup_and_handles_late_starts(self):
        self.assertEqual(enrichment.window_seconds(1000, [4600, 3700]), 2640)
        self.assertEqual(enrichment.window_seconds(3650, [4600, 3700]), 0)
        self.assertEqual(enrichment.window_seconds(3800, [4600, 3700]), 0)

    def test_retry_cannot_cross_work_deadline(self):
        with patch.object(enrichment.time, "monotonic", return_value=100), patch.object(
                enrichment.time, "sleep") as sleep:
            pacer = enrichment.GeminiPacer(400)
            with self.assertRaises(enrichment.GeminiQuotaExceeded):
                pacer.throttle(self.quota("RequestsPerMinute", "300s"), False)
            sleep.assert_not_called()
            self.assertEqual(enrichment.GeminiPacer(120).begin(), 20)

    def test_window_processes_each_range_once_and_only_requeues_failure(self):
        self.publish([str(n) for n in range(201)])
        def model(text, *_):
            self.calls.append(text)
            if text == "5":
                raise ValueError()
            return {"facts": []}
        worker = self.worker(model)
        worker.max_new_calls = None
        self.assertEqual(enrichment.process_window(worker), 1)
        self.assertEqual((len(self.calls), worker.pending, worker.successful_calls), (201, 1, 200))
        self.assertEqual(enrichment.process_window(self.worker()), 0)
        self.assertEqual(self.calls[-1], "5")

    def test_window_stops_at_deadline_and_resumes(self):
        self.publish(["one", "two"])
        worker = self.worker()
        worker.pacer.deadline = 0
        self.assertEqual(enrichment.process_window(worker), 1)
        self.assertFalse(self.calls)
        self.assertEqual(enrichment.process_window(self.worker()), 0)
        self.assertEqual(self.calls, ["one", "two"])

    def test_partial_batch_does_not_double_count_hits(self):
        self.publish(["a", "a", "b", "c"])
        for pending in (2, 1, 0):
            worker = self.worker()
            worker.max_new_calls = 1
            enrichment.process_batch(worker)
            self.assertEqual((worker.total, worker.pending), (3, pending))
            self.assertIn(f"lakehouse_screener_enrichment_pending {pending}",
                          enrichment.batch_metrics(worker))

    def test_only_unique_nonempty_unfinished_descriptions_are_queued(self):
        self.publish(["", None, "  ", "Küche", "Küche", "Haus"])
        self.worker().enrich({"description": "Haus"})
        enrichment.process_batch(self.worker())
        self.assertEqual(self.calls, ["Haus", "Küche"])
        self.assertEqual(enrichment.process_batch(self.worker()), 0)
        self.publish(["Küche neu"])
        enrichment.process_batch(self.worker())
        self.assertEqual(self.calls[-1], "Küche neu")

    def test_cursor_survives_restarts_and_bounds_each_run(self):
        self.publish([f"Straße {i}" for i in range(201)])
        for expected in [100, 200, 201, 201]:
            enrichment.process_batch(self.worker())
            self.assertEqual(len(self.calls), expected)
        self.assertEqual(len(set(self.calls)), 201)

    def test_quota_and_failure_leave_only_unfinished_work(self):
        def model(text, *_):
            if text == "failed":
                raise RuntimeError()
            if text == "quota":
                raise enrichment.GeminiQuotaExceeded()
            return {"facts": []}
        self.publish(["ok", "failed", "quota", "later"])
        w = self.worker(model)
        enrichment.process_batch(w)
        self.assertEqual((w.successful_calls, w.failed_calls, w.new_calls), (1, 1, 3))
        enrichment.process_batch(self.worker())
        self.assertEqual(self.calls, ["failed", "quota", "later"])

    def test_completed_rows_and_empty_queue(self):
        w = self.worker()
        row = w.enrich({"description": "Haus"})
        self.assertEqual(enrichment.publish_pending(w, [row]), 0)
        self.assertEqual(enrichment.process_batch(w), 0)
        self.assertEqual(self.calls, ["Haus"])

    def test_bad_description_does_not_block_next_batch(self):
        self.publish([str(i) for i in range(101)])
        def fail(*_):
            raise RuntimeError()
        self.assertEqual(enrichment.process_batch(self.worker(fail)), 2)
        self.assertEqual(enrichment.process_batch(self.worker()), 1)
        self.assertEqual(self.calls, ["100"])
        self.assertEqual(enrichment.process_batch(self.worker()), 0)

    def test_interrupted_publication_preserves_previous_queue(self):
        self.publish(["previous"])
        with patch.object(enrichment, "_save_queue", side_effect=OSError):
            with self.assertRaises(OSError):
                self.publish(["incomplete"])
        enrichment.process_batch(self.worker())
        self.assertEqual(self.calls, ["previous"])


if __name__ == "__main__":
    unittest.main()
