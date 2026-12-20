"""FastAPI server for the Real-Time Payment Risk & Transaction Intelligence Dashboard."""

from __future__ import annotations

import asyncio
import csv
import io
import os
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import Literal

from dotenv import load_dotenv
from fastapi import FastAPI, Query
from fastapi.responses import FileResponse, StreamingResponse
from pydantic import BaseModel, Field

from dashboard.engine import PaymentPipelineEngine

load_dotenv()

STATIC_DIR = Path(__file__).resolve().parent / "static"
SEED_EVENTS = max(0, int(os.getenv("DASHBOARD_SEED_EVENTS", "120")))
AUTO_SIMULATE = os.getenv("DASHBOARD_AUTO_SIMULATE", "true").lower() in {"1", "true", "yes"}
SIMULATE_INTERVAL = max(0.5, float(os.getenv("DASHBOARD_SIMULATE_INTERVAL_SECONDS", "3.0")))

engine = PaymentPipelineEngine()
if SEED_EVENTS > 0:
    engine.seed_historical(SEED_EVENTS)


async def _background_simulator() -> None:
    while True:
        await asyncio.sleep(SIMULATE_INTERVAL)
        engine.simulate_batch(count=1, event_type="auto")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    task: asyncio.Task[None] | None = None
    if AUTO_SIMULATE:
        task = asyncio.create_task(_background_simulator())
    try:
        yield
    finally:
        if task is not None:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task


app = FastAPI(
    title="Real-Time Payment Risk & Transaction Intelligence API",
    description=(
        "Interactive live demo of the Kafka, Spark Structured Streaming, and "
        "Snowflake payment intelligence pipeline."
    ),
    version="1.0.0",
    lifespan=lifespan,
)


class SimulateRequest(BaseModel):
    event_type: Literal["auto", "normal", "duplicate", "late", "invalid", "malformed", "unknown_ref"] = "auto"
    count: int = Field(default=1, ge=1, le=50)


@app.get("/", include_in_schema=False)
def serve_index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/health")
def health() -> dict[str, str]:
    return {"status": "ok", "run_id": engine.run_id}


@app.get("/api/summary")
def summary() -> dict:
    return engine.get_summary()


@app.get("/api/marts/risk")
def mart_risk(
    tier: str | None = Query(default=None, description="Optional filter: HIGH, MEDIUM, LOW"),
    limit: int = Query(default=100, ge=1, le=500),
) -> list[dict]:
    return engine.get_risk_mart(tier=tier, limit=limit)


@app.get("/api/marts/customers")
def mart_customers(limit: int = Query(default=50, ge=1, le=500)) -> list[dict]:
    return engine.get_customer_mart(limit=limit)


@app.get("/api/marts/merchants")
def mart_merchants(limit: int = Query(default=50, ge=1, le=500)) -> list[dict]:
    return engine.get_merchant_mart(limit=limit)


@app.get("/api/dlq")
def dlq(limit: int = Query(default=50, ge=1, le=200)) -> list[dict]:
    return engine.get_dlq_events(limit=limit)


@app.get("/api/late")
def late(limit: int = Query(default=50, ge=1, le=200)) -> list[dict]:
    return engine.get_late_events(limit=limit)


@app.post("/api/simulate")
def simulate(request: SimulateRequest) -> dict:
    results = engine.simulate_batch(count=request.count, event_type=request.event_type)
    return {
        "injected": len(results),
        "event_type": request.event_type,
        "results": results[:10],
        "summary": engine.get_summary(),
    }


@app.get("/api/export/risk.csv")
def export_risk_csv() -> StreamingResponse:
    rows = engine.get_risk_mart(limit=500)
    buffer = io.StringIO()
    columns = [
        "transaction_id",
        "event_time",
        "customer_id",
        "customer_risk_level",
        "merchant_id",
        "merchant_name",
        "merchant_category",
        "merchant_risk_level",
        "amount",
        "currency",
        "distance_from_customer_home_km",
        "customer_merchant_same_state",
        "arrival_lag_seconds",
        "risk_score",
        "risk_tier",
    ]
    writer = csv.DictWriter(buffer, fieldnames=columns, extrasaction="ignore")
    writer.writeheader()
    writer.writerows(rows)
    buffer.seek(0)
    return StreamingResponse(
        iter([buffer.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=payment_risk_mart.csv"},
    )
