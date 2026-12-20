"""In-memory streaming pipeline simulator mirroring the Spark & Snowflake layers.

Implements the same business logic as the Kafka/Spark/Snowflake pipeline:
1. Syntax & business-rule validation (mirroring spark/validation_stream.py)
2. Stateful deduplication & late-event SLA routing (spark/stateful_processing.py)
3. Reference enrichment & clamped Haversine features (spark/enrichment_stream.py)
4. Explainable heuristic risk scoring 0-100 & tiers (snowflake/marts.sql)
5. Analytical Customer, Merchant, and Payment Risk marts + velocity windows
"""

from __future__ import annotations

import json
import math
import random
import threading
import uuid
from collections import Counter, defaultdict, deque
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

EARTH_RADIUS_KM = 6371.0088
SUPPORTED_CURRENCIES = frozenset({"USD", "EUR", "GBP", "CAD"})
SUPPORTED_EVENT_VERSION = 1
MAX_REALTIME_LATENESS_SECONDS = 15 * 60
MAX_STORED_EVENTS = 2500

BASE_DIR = Path(__file__).resolve().parent.parent
DEFAULT_CUSTOMER_FILE = BASE_DIR / "data" / "customers" / "customers.json"
DEFAULT_MERCHANT_FILE = BASE_DIR / "data" / "merchants" / "merchants.json"


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def parse_iso_timestamp(value: str | None) -> datetime | None:
    if not value or not isinstance(value, str):
        return None
    normalized = value.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(normalized)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None


def haversine_km(
    lat1: float,
    lon1: float,
    lat2: float,
    lon2: float,
) -> float:
    """Compute great-circle distance in km with clamping to prevent NaN."""
    r_lat1 = math.radians(lat1)
    r_lon1 = math.radians(lon1)
    r_lat2 = math.radians(lat2)
    r_lon2 = math.radians(lon2)

    d_lat = r_lat2 - r_lat1
    d_lon = r_lon2 - r_lon1

    a = (
        math.sin(d_lat / 2.0) ** 2
        + math.cos(r_lat1) * math.cos(r_lat2) * math.sin(d_lon / 2.0) ** 2
    )
    a = min(1.0, max(0.0, a))
    return round(2.0 * EARTH_RADIUS_KM * math.asin(math.sqrt(a)), 2)


def validate_payload(raw_payload: str) -> dict[str, Any]:
    """Validate raw JSON payload following spark/validation_stream.py rules."""
    try:
        record = json.loads(raw_payload)
        if not isinstance(record, dict):
            return {
                "is_valid": False,
                "rejection_type": "SYNTAX",
                "rejection_reason": "MALFORMED_JSON",
                "parsed": None,
                "event_timestamp": None,
            }
    except (json.JSONDecodeError, TypeError):
        return {
            "is_valid": False,
            "rejection_type": "SYNTAX",
            "rejection_reason": "MALFORMED_JSON",
            "parsed": None,
            "event_timestamp": None,
        }

    reasons: list[str] = []

    def is_blank(val: Any) -> bool:
        return val is None or not isinstance(val, str) or len(val.strip()) == 0

    if is_blank(record.get("transaction_id")):
        reasons.append("MISSING_TRANSACTION_ID")
    if is_blank(record.get("run_id")):
        reasons.append("MISSING_RUN_ID")
    if is_blank(record.get("customer_id")):
        reasons.append("MISSING_CUSTOMER_ID")
    if is_blank(record.get("merchant_id")):
        reasons.append("MISSING_MERCHANT_ID")

    amount = record.get("amount")
    if not isinstance(amount, (int, float)) or isinstance(amount, bool) or math.isnan(amount):
        reasons.append("MISSING_OR_INVALID_AMOUNT")
    elif amount <= 0:
        reasons.append("NON_POSITIVE_AMOUNT")

    currency = record.get("currency")
    if is_blank(currency):
        reasons.append("MISSING_CURRENCY")
    elif currency not in SUPPORTED_CURRENCIES:
        reasons.append("UNSUPPORTED_CURRENCY")

    lat = record.get("latitude")
    if not isinstance(lat, (int, float)) or isinstance(lat, bool):
        reasons.append("MISSING_LATITUDE")
    elif lat < -90 or lat > 90:
        reasons.append("INVALID_LATITUDE")

    lon = record.get("longitude")
    if not isinstance(lon, (int, float)) or isinstance(lon, bool):
        reasons.append("MISSING_LONGITUDE")
    elif lon < -180 or lon > 180:
        reasons.append("INVALID_LONGITUDE")

    if is_blank(record.get("device_id")):
        reasons.append("MISSING_DEVICE_ID")

    raw_event_time = record.get("event_time")
    parsed_ts = parse_iso_timestamp(raw_event_time) if isinstance(raw_event_time, str) else None
    if is_blank(raw_event_time):
        reasons.append("MISSING_EVENT_TIME")
    elif parsed_ts is None:
        reasons.append("INVALID_EVENT_TIME")

    event_version = record.get("event_version")
    if event_version is None or isinstance(event_version, bool) or not isinstance(event_version, int):
        reasons.append("MISSING_EVENT_VERSION")
    elif event_version != SUPPORTED_EVENT_VERSION:
        reasons.append("UNSUPPORTED_EVENT_VERSION")

    if reasons:
        return {
            "is_valid": False,
            "rejection_type": "BUSINESS_RULE",
            "rejection_reason": "|".join(reasons),
            "parsed": record,
            "event_timestamp": parsed_ts,
        }

    return {
        "is_valid": True,
        "rejection_type": None,
        "rejection_reason": None,
        "parsed": record,
        "event_timestamp": parsed_ts,
    }


def compute_risk_score(
    *,
    customer_risk_level: str,
    merchant_risk_level: str,
    amount: float,
    same_state: bool,
    distance_from_home_km: float,
    arrival_lag_seconds: int,
) -> dict[str, Any]:
    """Compute explainable 0-100 risk score matching snowflake/marts.sql."""
    score = 0

    if customer_risk_level == "HIGH":
        score += 30
    elif customer_risk_level == "MEDIUM":
        score += 15

    if merchant_risk_level == "HIGH":
        score += 25
    elif merchant_risk_level == "MEDIUM":
        score += 10

    if amount >= 1000:
        score += 20
    elif amount >= 500:
        score += 10

    if not same_state:
        score += 10

    if distance_from_home_km >= 1000:
        score += 10
    elif distance_from_home_km >= 300:
        score += 5

    if arrival_lag_seconds > 300:
        score += 5

    score = min(100, score)

    if score >= 50:
        tier = "HIGH"
    elif score >= 25:
        tier = "MEDIUM"
    else:
        tier = "LOW"

    return {
        "risk_score": score,
        "risk_tier": tier,
        "high_amount_flag": amount >= 500,
        "out_of_state_flag": not same_state,
        "distance_anomaly_flag": distance_from_home_km >= 300,
        "high_risk_customer_flag": customer_risk_level == "HIGH",
        "high_risk_merchant_flag": merchant_risk_level == "HIGH",
    }


class PaymentPipelineEngine:
    """Thread-safe streaming pipeline simulator backed by real reference datasets."""

    def __init__(
        self,
        customer_file: Path | str = DEFAULT_CUSTOMER_FILE,
        merchant_file: Path | str = DEFAULT_MERCHANT_FILE,
        max_lateness_seconds: int = MAX_REALTIME_LATENESS_SECONDS,
    ) -> None:
        self.lock = threading.RLock()
        self.max_lateness_seconds = max_lateness_seconds
        self.started_at = utc_now()
        self.run_id = f"DEMO_{self.started_at.strftime('%Y%m%d_%H%M%S')}"

        with Path(customer_file).open("r", encoding="utf-8") as fh:
            customers_list = json.load(fh)
        with Path(merchant_file).open("r", encoding="utf-8") as fh:
            merchants_list = json.load(fh)

        self.customers_list: list[dict[str, Any]] = customers_list
        self.merchants_list: list[dict[str, Any]] = merchants_list
        self.customers: dict[str, dict[str, Any]] = {
            c["customer_id"]: c for c in customers_list
        }
        self.merchants: dict[str, dict[str, Any]] = {
            m["merchant_id"]: m for m in merchants_list
        }

        self.offset_counter = 0
        self.stage_counts: Counter[str] = Counter()
        self.dlq_reason_counts: Counter[str] = Counter()
        self.risk_tier_counts: Counter[str] = Counter()
        self.seen_transaction_ids: set[str] = set()
        self.recent_valid_payloads: deque[dict[str, Any]] = deque(maxlen=200)

        self.silver_transactions: deque[dict[str, Any]] = deque(maxlen=MAX_STORED_EVENTS)
        self.dlq_events: deque[dict[str, Any]] = deque(maxlen=500)
        self.late_events: deque[dict[str, Any]] = deque(maxlen=500)
        self.timeline_buckets: dict[str, dict[str, Any]] = {}

        self.customer_stats: dict[str, dict[str, Any]] = {}
        self.merchant_stats: dict[str, dict[str, Any]] = {}

        self.gross_volume = 0.0
        self.out_of_state_count = 0

    def _next_offset(self) -> tuple[int, int]:
        self.offset_counter += 1
        partition = self.offset_counter % 6
        return partition, self.offset_counter

    def generate_event(
        self,
        event_type: str = "auto",
        *,
        event_time_override: datetime | None = None,
    ) -> tuple[str, str]:
        """Generate a raw Kafka JSON payload matching producer/payment_simulator.py."""
        if event_type == "auto":
            event_type = random.choices(
                ["normal", "duplicate", "late", "invalid", "malformed", "unknown_ref"],
                weights=[82, 5, 4, 4, 3, 2],
                k=1,
            )[0]

        if event_type == "malformed":
            return "malformed", '{"transaction_id":"BROKEN","customer_id":"C00001","amount":125.00'

        if event_type == "duplicate":
            with self.lock:
                if self.recent_valid_payloads:
                    dup = dict(random.choice(list(self.recent_valid_payloads)))
                    return "duplicate", json.dumps(dup)

        customer = random.choice(self.customers_list)
        merchant = random.choice(self.merchants_list)
        now = event_time_override or utc_now()
        amount = round(max(1.0, random.lognormvariate(4.4, 1.0)), 2)

        tx: dict[str, Any] = {
            "transaction_id": f"TX_{uuid.uuid4().hex[:16].upper()}",
            "run_id": self.run_id,
            "customer_id": customer["customer_id"],
            "merchant_id": merchant["merchant_id"],
            "amount": amount,
            "currency": "USD",
            "latitude": round(merchant["latitude"] + random.uniform(-0.03, 0.03), 6),
            "longitude": round(merchant["longitude"] + random.uniform(-0.03, 0.03), 6),
            "device_id": f"DEV_{random.randint(1, 3000):05d}",
            "event_time": iso_utc(now),
            "event_version": 1,
        }

        if event_type == "late":
            delay_minutes = random.randint(16, 45)
            tx["event_time"] = iso_utc(now - timedelta(minutes=delay_minutes))
        elif event_type == "invalid":
            kind = random.choice(
                ["negative_amount", "missing_customer", "unsupported_currency", "invalid_lat"]
            )
            if kind == "negative_amount":
                tx["amount"] = -round(random.uniform(10.0, 500.0), 2)
            elif kind == "missing_customer":
                tx["customer_id"] = None
            elif kind == "unsupported_currency":
                tx["currency"] = "XYZ"
            else:
                tx["latitude"] = 123.45
        elif event_type == "unknown_ref":
            tx["customer_id"] = "C99999"

        return event_type, json.dumps(tx)

    def ingest_raw(self, raw_payload: str, *, simulated_kind: str = "custom") -> dict[str, Any]:
        """Process a single raw JSON payload through all pipeline stages."""
        with self.lock:
            now = utc_now()
            partition, offset = self._next_offset()
            self.stage_counts["raw"] += 1

            # Stage 1: Validation
            validation = validate_payload(raw_payload)
            if not validation["is_valid"]:
                self.stage_counts["dlq"] += 1
                self.dlq_reason_counts[validation["rejection_reason"]] += 1
                dlq_event = {
                    "dlq_event_id": f"transactions.raw:{partition}:{offset}",
                    "pipeline_stage": "VALIDATION",
                    "rejection_type": validation["rejection_type"],
                    "rejection_reason": validation["rejection_reason"],
                    "rejected_at": iso_utc(now),
                    "source_partition": partition,
                    "source_offset": offset,
                    "raw_payload": raw_payload[:240],
                }
                self.dlq_events.appendleft(dlq_event)
                return {"outcome": "dlq", "stage": "VALIDATION", "event": dlq_event}

            record = validation["parsed"]
            event_ts: datetime = validation["event_timestamp"]
            self.stage_counts["valid"] += 1
            self.recent_valid_payloads.append(record)

            # Stage 2: Late-event SLA & stateful deduplication
            arrival_lag = max(0, int((now - event_ts).total_seconds()))
            if arrival_lag > self.max_lateness_seconds:
                self.stage_counts["late"] += 1
                late_event = {
                    "transaction_id": record["transaction_id"],
                    "customer_id": record["customer_id"],
                    "merchant_id": record["merchant_id"],
                    "amount": round(float(record["amount"]), 2),
                    "currency": record["currency"],
                    "event_time": iso_utc(event_ts),
                    "processing_timestamp": iso_utc(now),
                    "arrival_lag_seconds": arrival_lag,
                    "late_reason": "ARRIVAL_LATENESS_THRESHOLD_EXCEEDED",
                    "source_partition": partition,
                    "source_offset": offset,
                }
                self.late_events.appendleft(late_event)
                return {"outcome": "late", "stage": "STATEFUL", "event": late_event}

            tx_id = record["transaction_id"]
            if tx_id in self.seen_transaction_ids:
                self.stage_counts["duplicates_dropped"] += 1
                return {
                    "outcome": "duplicate_dropped",
                    "stage": "STATEFUL",
                    "transaction_id": tx_id,
                }

            self.seen_transaction_ids.add(tx_id)
            self.stage_counts["deduped"] += 1

            # Stage 3: Stream-static enrichment
            customer = self.customers.get(record["customer_id"])
            merchant = self.merchants.get(record["merchant_id"])
            missing_refs: list[str] = []
            if customer is None:
                missing_refs.append("MISSING_CUSTOMER_REFERENCE")
            if merchant is None:
                missing_refs.append("MISSING_MERCHANT_REFERENCE")

            if missing_refs:
                reason = "|".join(missing_refs)
                self.stage_counts["dlq"] += 1
                self.dlq_reason_counts[reason] += 1
                dlq_event = {
                    "dlq_event_id": f"transactions.deduped:{partition}:{offset}",
                    "pipeline_stage": "ENRICHMENT",
                    "rejection_type": "REFERENCE_DATA",
                    "rejection_reason": reason,
                    "rejected_at": iso_utc(now),
                    "source_partition": partition,
                    "source_offset": offset,
                    "raw_payload": raw_payload[:240],
                }
                self.dlq_events.appendleft(dlq_event)
                return {"outcome": "dlq", "stage": "ENRICHMENT", "event": dlq_event}

            amount = round(float(record["amount"]), 2)
            home_dist = haversine_km(
                customer["home_latitude"],
                customer["home_longitude"],
                float(record["latitude"]),
                float(record["longitude"]),
            )
            merchant_dist = haversine_km(
                merchant["latitude"],
                merchant["longitude"],
                float(record["latitude"]),
                float(record["longitude"]),
            )
            same_state = customer["home_state"] == merchant["state"]

            # Stage 4: Risk Mart scoring (mirroring snowflake/marts.sql)
            risk = compute_risk_score(
                customer_risk_level=customer["risk_level"],
                merchant_risk_level=merchant["merchant_risk_level"],
                amount=amount,
                same_state=same_state,
                distance_from_home_km=home_dist,
                arrival_lag_seconds=arrival_lag,
            )

            enriched = {
                "transaction_id": tx_id,
                "run_id": record["run_id"],
                "customer_id": customer["customer_id"],
                "customer_segment": customer["segment"],
                "customer_risk_level": customer["risk_level"],
                "customer_home_city": customer["home_city"],
                "customer_home_state": customer["home_state"],
                "merchant_id": merchant["merchant_id"],
                "merchant_name": merchant["merchant_name"],
                "merchant_category": merchant["merchant_category"],
                "merchant_city": merchant["city"],
                "merchant_state": merchant["state"],
                "merchant_risk_level": merchant["merchant_risk_level"],
                "amount": amount,
                "currency": record["currency"],
                "device_id": record["device_id"],
                "event_time": iso_utc(event_ts),
                "arrival_lag_seconds": arrival_lag,
                "distance_from_customer_home_km": home_dist,
                "distance_from_merchant_km": merchant_dist,
                "customer_merchant_same_state": same_state,
                "kafka_partition": partition,
                "kafka_offset": offset,
                "simulated_kind": simulated_kind,
                **risk,
            }

            self.stage_counts["enriched"] += 1
            self.risk_tier_counts[risk["risk_tier"]] += 1
            self.gross_volume = round(self.gross_volume + amount, 2)
            if not same_state:
                self.out_of_state_count += 1

            self.silver_transactions.appendleft(enriched)
            self._update_marts(enriched)
            self._update_timeline(event_ts, amount, risk["risk_tier"])

            return {"outcome": "enriched", "stage": "SILVER", "event": enriched}

    def _update_marts(self, tx: dict[str, Any]) -> None:
        cid = tx["customer_id"]
        c_stat = self.customer_stats.get(cid)
        if c_stat is None:
            c_stat = {
                "customer_id": cid,
                "segment": tx["customer_segment"],
                "risk_level": tx["customer_risk_level"],
                "home_city": tx["customer_home_city"],
                "home_state": tx["customer_home_state"],
                "transaction_count": 0,
                "total_payment_amount": 0.0,
                "max_payment_amount": 0.0,
                "merchants": set(),
                "out_of_state_transactions": 0,
                "total_distance_km": 0.0,
                "max_distance_km": 0.0,
                "last_transaction_at": tx["event_time"],
            }
            self.customer_stats[cid] = c_stat

        c_stat["transaction_count"] += 1
        c_stat["total_payment_amount"] = round(c_stat["total_payment_amount"] + tx["amount"], 2)
        c_stat["max_payment_amount"] = max(c_stat["max_payment_amount"], tx["amount"])
        c_stat["merchants"].add(tx["merchant_id"])
        if not tx["customer_merchant_same_state"]:
            c_stat["out_of_state_transactions"] += 1
        c_stat["total_distance_km"] += tx["distance_from_customer_home_km"]
        c_stat["max_distance_km"] = max(
            c_stat["max_distance_km"], tx["distance_from_customer_home_km"]
        )
        c_stat["last_transaction_at"] = tx["event_time"]

        mid = tx["merchant_id"]
        m_stat = self.merchant_stats.get(mid)
        if m_stat is None:
            m_stat = {
                "merchant_id": mid,
                "merchant_name": tx["merchant_name"],
                "merchant_category": tx["merchant_category"],
                "city": tx["merchant_city"],
                "state": tx["merchant_state"],
                "merchant_risk_level": tx["merchant_risk_level"],
                "transaction_count": 0,
                "gross_payment_volume": 0.0,
                "max_transaction_amount": 0.0,
                "customers": set(),
                "high_risk_customer_transactions": 0,
                "out_of_state_customer_transactions": 0,
                "last_transaction_at": tx["event_time"],
            }
            self.merchant_stats[mid] = m_stat

        m_stat["transaction_count"] += 1
        m_stat["gross_payment_volume"] = round(m_stat["gross_payment_volume"] + tx["amount"], 2)
        m_stat["max_transaction_amount"] = max(m_stat["max_transaction_amount"], tx["amount"])
        m_stat["customers"].add(cid)
        if tx["customer_risk_level"] == "HIGH":
            m_stat["high_risk_customer_transactions"] += 1
        if not tx["customer_merchant_same_state"]:
            m_stat["out_of_state_customer_transactions"] += 1
        m_stat["last_transaction_at"] = tx["event_time"]

    def _update_timeline(self, event_ts: datetime, amount: float, risk_tier: str) -> None:
        bucket_key = event_ts.strftime("%H:%M")
        bucket = self.timeline_buckets.get(bucket_key)
        if bucket is None:
            bucket = {
                "bucket": bucket_key,
                "count": 0,
                "volume": 0.0,
                "high_risk": 0,
                "medium_risk": 0,
                "low_risk": 0,
            }
            self.timeline_buckets[bucket_key] = bucket
        bucket["count"] += 1
        bucket["volume"] = round(bucket["volume"] + amount, 2)
        bucket[f"{risk_tier.lower()}_risk"] += 1

        if len(self.timeline_buckets) > 30:
            oldest_key = sorted(self.timeline_buckets.keys())[0]
            del self.timeline_buckets[oldest_key]

    def simulate_batch(self, count: int = 1, event_type: str = "auto") -> list[dict[str, Any]]:
        results = []
        for _ in range(count):
            kind, payload = self.generate_event(event_type=event_type)
            results.append(self.ingest_raw(payload, simulated_kind=kind))
        return results

    def seed_historical(self, count: int = 120) -> None:
        """Seed realistic recent activity across the last 12 minutes so charts start full."""
        now = utc_now()
        for i in range(count):
            offset_seconds = int((count - i) * (12 * 60) / max(count, 1))
            ts = now - timedelta(seconds=offset_seconds)
            kind, payload = self.generate_event(event_type="auto", event_time_override=ts)
            self.ingest_raw(payload, simulated_kind=kind)

    def get_summary(self) -> dict[str, Any]:
        with self.lock:
            now = utc_now()
            cutoff_5m = now - timedelta(minutes=5)
            cutoff_1h = now - timedelta(hours=1)
            velocity_5m = 0
            velocity_1h = 0
            volume_5m = 0.0

            category_volume: dict[str, float] = defaultdict(float)
            for tx in self.silver_transactions:
                ts = parse_iso_timestamp(tx["event_time"])
                if ts and ts >= cutoff_5m:
                    velocity_5m += 1
                    volume_5m += tx["amount"]
                if ts and ts >= cutoff_1h:
                    velocity_1h += 1
                category_volume[tx["merchant_category"]] += tx["amount"]

            enriched_count = self.stage_counts["enriched"]
            avg_ticket = round(self.gross_volume / enriched_count, 2) if enriched_count else 0.0

            top_categories = [
                {"category": k, "volume": round(v, 2)}
                for k, v in sorted(category_volume.items(), key=lambda x: x[1], reverse=True)
            ]

            timeline = [
                self.timeline_buckets[k] for k in sorted(self.timeline_buckets.keys())
            ]

            return {
                "run_id": self.run_id,
                "started_at": iso_utc(self.started_at),
                "updated_at": iso_utc(now),
                "reference_counts": {
                    "customers": len(self.customers),
                    "merchants": len(self.merchants),
                },
                "pipeline_counts": {
                    "raw": self.stage_counts["raw"],
                    "valid": self.stage_counts["valid"],
                    "deduped": self.stage_counts["deduped"],
                    "duplicates_dropped": self.stage_counts["duplicates_dropped"],
                    "enriched": enriched_count,
                    "dlq": self.stage_counts["dlq"],
                    "late": self.stage_counts["late"],
                },
                "kpis": {
                    "gross_volume": round(self.gross_volume, 2),
                    "avg_transaction_amount": avg_ticket,
                    "out_of_state_count": self.out_of_state_count,
                    "out_of_state_pct": round(
                        (self.out_of_state_count / enriched_count) * 100, 1
                    )
                    if enriched_count
                    else 0.0,
                    "velocity_5m_count": velocity_5m,
                    "velocity_5m_volume": round(volume_5m, 2),
                    "velocity_1h_count": velocity_1h,
                },
                "risk_tiers": {
                    "HIGH": self.risk_tier_counts["HIGH"],
                    "MEDIUM": self.risk_tier_counts["MEDIUM"],
                    "LOW": self.risk_tier_counts["LOW"],
                },
                "dlq_reasons": [
                    {"reason": k, "count": v}
                    for k, v in self.dlq_reason_counts.most_common(8)
                ],
                "top_categories": top_categories,
                "timeline": timeline,
            }

    def get_risk_mart(self, *, tier: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        with self.lock:
            rows = list(self.silver_transactions)
            if tier and tier.upper() in {"HIGH", "MEDIUM", "LOW"}:
                target = tier.upper()
                rows = [r for r in rows if r["risk_tier"] == target]
            return rows[:limit]

    def get_customer_mart(self, limit: int = 50) -> list[dict[str, Any]]:
        with self.lock:
            rows = [
                {
                    "customer_id": s["customer_id"],
                    "segment": s["segment"],
                    "risk_level": s["risk_level"],
                    "home_city": s["home_city"],
                    "home_state": s["home_state"],
                    "transaction_count": s["transaction_count"],
                    "total_payment_amount": s["total_payment_amount"],
                    "avg_payment_amount": round(
                        s["total_payment_amount"] / s["transaction_count"], 2
                    ),
                    "max_payment_amount": s["max_payment_amount"],
                    "unique_merchants": len(s["merchants"]),
                    "out_of_state_transactions": s["out_of_state_transactions"],
                    "avg_distance_from_home_km": round(
                        s["total_distance_km"] / s["transaction_count"], 2
                    ),
                    "max_distance_from_home_km": s["max_distance_km"],
                    "last_transaction_at": s["last_transaction_at"],
                }
                for s in self.customer_stats.values()
            ]
            rows.sort(key=lambda r: r["total_payment_amount"], reverse=True)
            return rows[:limit]

    def get_merchant_mart(self, limit: int = 50) -> list[dict[str, Any]]:
        with self.lock:
            rows = [
                {
                    "merchant_id": s["merchant_id"],
                    "merchant_name": s["merchant_name"],
                    "merchant_category": s["merchant_category"],
                    "city": s["city"],
                    "state": s["state"],
                    "merchant_risk_level": s["merchant_risk_level"],
                    "transaction_count": s["transaction_count"],
                    "gross_payment_volume": s["gross_payment_volume"],
                    "avg_transaction_amount": round(
                        s["gross_payment_volume"] / s["transaction_count"], 2
                    ),
                    "max_transaction_amount": s["max_transaction_amount"],
                    "unique_customers": len(s["customers"]),
                    "high_risk_customer_transactions": s["high_risk_customer_transactions"],
                    "out_of_state_customer_transactions": s["out_of_state_customer_transactions"],
                    "last_transaction_at": s["last_transaction_at"],
                }
                for s in self.merchant_stats.values()
            ]
            rows.sort(key=lambda r: r["gross_payment_volume"], reverse=True)
            return rows[:limit]

    def get_dlq_events(self, limit: int = 50) -> list[dict[str, Any]]:
        with self.lock:
            return list(self.dlq_events)[:limit]

    def get_late_events(self, limit: int = 50) -> list[dict[str, Any]]:
        with self.lock:
            return list(self.late_events)[:limit]
