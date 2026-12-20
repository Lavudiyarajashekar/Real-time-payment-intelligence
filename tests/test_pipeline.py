"""Unit tests for the Real-Time Payment Risk & Transaction Intelligence Platform."""

from __future__ import annotations

import json
import math
import unittest
from datetime import timedelta
from pathlib import Path

from dashboard.engine import (
    PaymentPipelineEngine,
    compute_risk_score,
    haversine_km,
    iso_utc,
    utc_now,
    validate_payload,
)
from producer.customer_generator import generate_customer
from producer.merchant_generator import generate_merchant

ROOT = Path(__file__).resolve().parent.parent


class TestReferenceGenerators(unittest.TestCase):
    def test_customer_schema(self) -> None:
        customer = generate_customer(1)
        self.assertEqual(customer["customer_id"], "C00001")
        self.assertIn(customer["segment"], {"STANDARD", "PREMIUM", "HIGH_NET_WORTH"})
        self.assertIn(customer["risk_level"], {"LOW", "MEDIUM", "HIGH"})
        self.assertGreaterEqual(customer["account_age_days"], 30)

    def test_merchant_schema(self) -> None:
        merchant = generate_merchant(7)
        self.assertEqual(merchant["merchant_id"], "M0007")
        self.assertEqual(merchant["merchant_name"], "Merchant_0007")
        self.assertIn(merchant["merchant_risk_level"], {"LOW", "MEDIUM", "HIGH"})


class TestValidationAndEnrichment(unittest.TestCase):
    def _valid_tx(self, **overrides) -> dict:
        tx = {
            "transaction_id": "TX_TEST0001",
            "run_id": "RUN_TEST",
            "customer_id": "C00001",
            "merchant_id": "M0001",
            "amount": 125.50,
            "currency": "USD",
            "latitude": 32.7767,
            "longitude": -96.7970,
            "device_id": "DEV_00001",
            "event_time": iso_utc(utc_now()),
            "event_version": 1,
        }
        tx.update(overrides)
        return tx

    def test_malformed_json_rejected_as_syntax(self) -> None:
        result = validate_payload('{"transaction_id":"BROKEN"')
        self.assertFalse(result["is_valid"])
        self.assertEqual(result["rejection_type"], "SYNTAX")
        self.assertEqual(result["rejection_reason"], "MALFORMED_JSON")

    def test_business_rule_multiple_reasons(self) -> None:
        payload = json.dumps(self._valid_tx(amount=-10.0, currency="XYZ", latitude=999))
        result = validate_payload(payload)
        self.assertFalse(result["is_valid"])
        self.assertEqual(result["rejection_type"], "BUSINESS_RULE")
        self.assertIn("NON_POSITIVE_AMOUNT", result["rejection_reason"])
        self.assertIn("UNSUPPORTED_CURRENCY", result["rejection_reason"])
        self.assertIn("INVALID_LATITUDE", result["rejection_reason"])

    def test_valid_payload_passes(self) -> None:
        result = validate_payload(json.dumps(self._valid_tx()))
        self.assertTrue(result["is_valid"])
        self.assertIsNone(result["rejection_reason"])

    def test_haversine_edge_cases(self) -> None:
        # Identical points must return 0.0 (never NaN)
        self.assertEqual(haversine_km(32.7767, -96.7970, 32.7767, -96.7970), 0.0)
        # Antipodal points must not throw or produce NaN
        anti = haversine_km(0.0, 0.0, 0.0, 180.0)
        self.assertFalse(math.isnan(anti))
        self.assertAlmostEqual(anti, 20015.11, delta=5.0)
        # Dallas to New York sanity check (~2205 km)
        dist = haversine_km(32.7767, -96.7970, 40.7128, -74.0060)
        self.assertGreater(dist, 2100)
        self.assertLess(dist, 2300)

    def test_risk_score_bounds_and_tiers(self) -> None:
        low = compute_risk_score(
            customer_risk_level="LOW",
            merchant_risk_level="LOW",
            amount=25.0,
            same_state=True,
            distance_from_home_km=5.0,
            arrival_lag_seconds=2,
        )
        self.assertEqual(low["risk_score"], 0)
        self.assertEqual(low["risk_tier"], "LOW")

        high = compute_risk_score(
            customer_risk_level="HIGH",
            merchant_risk_level="HIGH",
            amount=2000.0,
            same_state=False,
            distance_from_home_km=1500.0,
            arrival_lag_seconds=600,
        )
        self.assertEqual(high["risk_score"], 100)
        self.assertEqual(high["risk_tier"], "HIGH")
        self.assertTrue(high["high_amount_flag"])
        self.assertTrue(high["out_of_state_flag"])
        self.assertTrue(high["distance_anomaly_flag"])


class TestPipelineEngine(unittest.TestCase):
    def test_dedup_late_dlq_and_enrichment(self) -> None:
        engine = PaymentPipelineEngine()
        customer = engine.customers_list[0]
        merchant = engine.merchants_list[0]

        tx = {
            "transaction_id": "TX_UNIT_001",
            "run_id": engine.run_id,
            "customer_id": customer["customer_id"],
            "merchant_id": merchant["merchant_id"],
            "amount": 650.0,
            "currency": "USD",
            "latitude": merchant["latitude"],
            "longitude": merchant["longitude"],
            "device_id": "DEV_00123",
            "event_time": iso_utc(utc_now()),
            "event_version": 1,
        }

        first = engine.ingest_raw(json.dumps(tx))
        self.assertEqual(first["outcome"], "enriched")

        dup = engine.ingest_raw(json.dumps(tx))
        self.assertEqual(dup["outcome"], "duplicate_dropped")

        late_tx = dict(tx, transaction_id="TX_UNIT_LATE", event_time=iso_utc(utc_now() - timedelta(minutes=25)))
        late = engine.ingest_raw(json.dumps(late_tx))
        self.assertEqual(late["outcome"], "late")

        unknown_tx = dict(tx, transaction_id="TX_UNIT_UNK", customer_id="C99999")
        dlq = engine.ingest_raw(json.dumps(unknown_tx))
        self.assertEqual(dlq["outcome"], "dlq")
        self.assertEqual(dlq["event"]["rejection_reason"], "MISSING_CUSTOMER_REFERENCE")

        summary = engine.get_summary()
        self.assertEqual(summary["pipeline_counts"]["enriched"], 1)
        self.assertEqual(summary["pipeline_counts"]["duplicates_dropped"], 1)
        self.assertEqual(summary["pipeline_counts"]["late"], 1)
        self.assertEqual(summary["pipeline_counts"]["dlq"], 1)


class TestRepoConfiguration(unittest.TestCase):
    def test_create_topics_includes_transactions_valid(self) -> None:
        sh_text = (ROOT / "scripts" / "create_topics.sh").read_text(encoding="utf-8")
        ps_text = (ROOT / "scripts" / "create_topics.ps1").read_text(encoding="utf-8")
        for topic in (
            "transactions.raw",
            "transactions.valid",
            "transactions.deduped",
            "transactions.enriched",
            "transactions.dlq",
            "transactions.late",
            "customer.metrics.5m",
            "customer.metrics.1h",
            "customer.metrics.24h",
            "merchant.metrics.5m",
        ):
            self.assertIn(topic, sh_text)
            self.assertIn(topic, ps_text)

    def test_connector_example_is_valid_json_without_real_key(self) -> None:
        cfg = json.loads((ROOT / "connector" / "snowflake-sink.example.json").read_text(encoding="utf-8"))
        self.assertIn("config", cfg)
        self.assertIn("<SINGLE_LINE_BASE64_PKCS8_PRIVATE_KEY>", cfg["config"]["snowflake.private.key"])

    def test_env_example_populated(self) -> None:
        env_text = (ROOT / ".env.example").read_text(encoding="utf-8")
        self.assertIn("KAFKA_BOOTSTRAP_SERVERS=", env_text)
        self.assertIn("SNOWFLAKE_ACCOUNT=", env_text)
        self.assertIn("SNOWFLAKE_PRIVATE_KEY_PATH=", env_text)


if __name__ == "__main__":
    unittest.main()
