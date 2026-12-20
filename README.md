# Real-Time Payment Risk & Transaction Intelligence Platform

[![Live Demo](https://img.shields.io/badge/Live%20Demo-Render-22c55e?style=for-the-badge)](https://payment-intelligence-dashboard-xv9h.onrender.com/)
[![CI](https://github.com/Lavudiyarajashekar/Real-time-payment-intelligence/actions/workflows/ci.yml/badge.svg)](https://github.com/Lavudiyarajashekar/Real-time-payment-intelligence/actions/workflows/ci.yml)

**Live Dashboard:** https://payment-intelligence-dashboard-xv9h.onrender.com/  
**API Docs (Swagger):** https://payment-intelligence-dashboard-xv9h.onrender.com/docs

An end-to-end, production-style data engineering platform for processing payment transactions in real time using **Apache Kafka, Apache Spark Structured Streaming, Snowflake, Docker, Python, and SQL**.

The project simulates payment activity, validates and processes events through a stateful streaming pipeline, handles malformed and late-arriving data, generates real-time behavioral metrics, loads data into Snowflake through Kafka Connect and Snowpipe Streaming, and maintains analytics-ready Customer, Merchant, and Payment Risk marts through incremental warehouse processing.

The focus of this project is **data engineering, streaming correctness, observability, lineage, recovery, and warehouse design** rather than fraud-model accuracy.

---

## Architecture

```mermaid
flowchart LR

    A[Payment Simulator] --> B[Kafka<br/>transactions.raw]

    B --> C[Spark Validation]

    C -->|Valid| D[transactions.valid]
    C -->|Invalid| E[transactions.dlq]

    D --> F[Spark Stateful Processing]

    F -->|Deduplicated| G[transactions.deduped]
    F -->|Late| H[transactions.late]

    G --> I[Stream-Static Enrichment]

    I --> J[transactions.enriched]
    I -->|Missing Reference| E

    J --> K[Velocity Metrics]

    K --> L[customer.metrics.5m]
    K --> M[customer.metrics.1h]
    K --> N[customer.metrics.24h]
    K --> O[merchant.metrics.5m]

    J --> P[Kafka Connect]
    L --> P
    M --> P
    N --> P
    O --> P
    E --> P
    H --> P

    P --> Q[Snowpipe Streaming]

    Q --> R[Snowflake RAW]

    R --> S[Snowflake Streams]

    S --> T[Triggered Tasks + MERGE]

    T --> U[Snowflake SILVER]

    U --> V[Dynamic Tables]

    V --> W[Customer Mart]
    V --> X[Merchant Mart]
    V --> Y[Payment Risk Mart]
```

---

## What This Project Demonstrates

This project was designed to model problems that appear in real streaming data platforms rather than only demonstrating a happy-path ETL pipeline.

It includes:

- Kafka-based event ingestion
- Partitioned streaming workloads
- Explicit event schemas
- Malformed JSON detection
- Business-rule validation
- Dead-letter queue architecture
- Event-time processing
- Watermarking
- Stateful transaction deduplication
- Late-event handling
- Spark checkpoint recovery
- Stream-static dimension enrichment
- Geographic feature generation
- Sliding-window velocity metrics
- Kafka Connect integration
- Snowpipe Streaming ingestion
- Semi-structured Snowflake RAW storage
- Strongly typed SILVER tables
- Kafka lineage preservation
- Warehouse-side deduplication
- Incremental CDC using Snowflake Streams
- Triggered Snowflake Tasks
- Idempotent `MERGE` operations
- Dynamic Tables for analytical marts
- Data reconciliation and quality validation

---

# Technology Stack

| Layer | Technology |
|---|---|
| Event Simulation | Python |
| Message Broker | Apache Kafka |
| Streaming Engine | Apache Spark Structured Streaming |
| Kafka Client | Confluent Kafka Python |
| Live Demo Dashboard | FastAPI, Uvicorn, Chart.js |
| Containerization | Docker / Docker Compose |
| Kafka → Warehouse | Kafka Connect |
| Snowflake Ingestion | Snowflake Kafka Connector / Snowpipe Streaming |
| Data Warehouse | Snowflake |
| Warehouse Processing | Snowflake SQL |
| Incremental CDC | Snowflake Streams |
| Orchestration | Snowflake Tasks |
| Analytics Layer | Snowflake Dynamic Tables |
| Testing & CI | Python `unittest`, GitHub Actions |
| Cloud Demo Hosting | Render (`render.yaml` / `Procfile`) |
| Data Format | JSON / VARIANT |
| Version Control | Git / GitHub |

---

# Repository Structure

```text
Real-time-payment-intelligence/
│
├── producer/
│   ├── payment_simulator.py
│   ├── customer_generator.py
│   └── merchant_generator.py
│
├── spark/
│   ├── transaction_stream.py
│   ├── validation_stream.py
│   ├── stateful_processing.py
│   ├── enrichment_stream.py
│   └── velocity_stream.py
│
├── dashboard/
│   ├── __init__.py
│   ├── engine.py
│   ├── app.py
│   └── static/
│       └── index.html
│
├── snowflake/
│   ├── setup.sql
│   ├── silver.sql
│   ├── streams.sql
│   ├── incremental_silver_tasks.sql
│   ├── marts.sql
│   ├── enable_change_tracking.sql
│   └── stage10_admin.sql
│
├── connector/
│   └── snowflake-sink.example.json
│
├── docker/
│   └── kafka-connect/
│       └── Dockerfile
│
├── scripts/
│   ├── create_topics.sh
│   └── create_topics.ps1
│
├── data/
│   ├── customers/
│   └── merchants/
│
├── tests/
│   └── test_pipeline.py
│
├── .github/
│   └── workflows/
│       └── ci.yml
│
├── docker-compose.yml
├── render.yaml
├── Procfile
├── requirements.txt
├── requirements-web.txt
├── .env.example
├── .gitignore
└── README.md
```

Runtime credentials, Spark checkpoints, generated archive files, and Snowflake private keys are intentionally excluded from source control.

---

# Pipeline Design

## 1. Payment Event Simulation

`producer/payment_simulator.py` generates payment transactions and publishes them to:

```text
transactions.raw
```

A transaction includes fields such as:

```json
{
  "transaction_id": "uuid",
  "run_id": "RUN_...",
  "customer_id": "C00001",
  "merchant_id": "M0001",
  "amount": 82.41,
  "currency": "USD",
  "latitude": 32.77,
  "longitude": -96.79,
  "device_id": "device_...",
  "event_time": "2026-09-21T18:20:00Z",
  "event_version": 1
}
```

The simulator intentionally produces several event categories:

```text
Normal
Duplicate
Late
Business-invalid
Malformed JSON
```

This makes the pipeline testable against realistic failure conditions.

---

# 2. Kafka Topics

The platform uses separate Kafka topics for distinct processing states.

```text
transactions.raw
transactions.valid
transactions.deduped
transactions.enriched

transactions.dlq
transactions.late

customer.metrics.5m
customer.metrics.1h
customer.metrics.24h

merchant.metrics.5m
```

Kafka preserves event ordering within partitions and acts as the communication layer between independent Spark streaming stages.

---

# 3. Validation and Dead-Letter Queue

The validation stream reads from:

```text
transactions.raw
```

and performs two levels of validation.

### Syntax validation

Malformed JSON is routed to:

```text
transactions.dlq
```

with:

```text
rejection_type = SYNTAX
rejection_reason = MALFORMED_JSON
```

### Business validation

Examples include:

```text
MISSING_TRANSACTION_ID
MISSING_CUSTOMER_ID
MISSING_MERCHANT_ID
NON_POSITIVE_AMOUNT
UNSUPPORTED_CURRENCY
INVALID_LATITUDE
INVALID_LONGITUDE
INVALID_EVENT_TIME
UNSUPPORTED_EVENT_VERSION
```

Valid events continue to:

```text
transactions.valid
```

The DLQ retains the original payload and Kafka lineage for debugging and auditing.

---

# 4. Stateful Deduplication and Late Events

Spark Structured Streaming performs event-time processing using a watermark.

```text
Watermark: 15 minutes
```

Transactions arriving within the real-time processing SLA continue through stateful deduplication based on:

```text
transaction_id
```

Duplicate transactions are removed within the watermark state boundary.

Events arriving beyond the configured lateness threshold are routed to:

```text
transactions.late
```

Late events are not considered invalid.

They represent valid business events that missed the real-time processing SLA and may later be processed through historical reprocessing workflows.

---

# 5. Reference Data Enrichment

Transactions are enriched using customer and merchant reference datasets.

Customer attributes include:

```text
segment
risk level
home city
home state
account age
home latitude / longitude
```

Merchant attributes include:

```text
merchant name
category
city
state
merchant risk level
latitude / longitude
```

Spark uses broadcast stream-static joins because the reference datasets are small relative to the transaction stream.

Records referencing unknown customers or merchants are sent to the DLQ instead of being silently dropped.

---

# 6. Geographic Features

The enrichment stage calculates features such as:

```text
distance_from_customer_home_km
distance_from_merchant_km
customer_merchant_same_state
```

Distance is calculated using the Haversine formula.

These features can support risk analysis without requiring an ML model.

---

# 7. Real-Time Velocity Metrics

Spark Structured Streaming generates stateful sliding-window metrics.

### Customer — 5 minutes

```text
transaction count
total payment amount
average transaction amount
maximum transaction amount
approximate unique merchants
```

### Customer — 1 hour

```text
transaction count
total payment amount
average transaction amount
maximum transaction amount
approximate unique merchants
out-of-state transactions
```

### Customer — 24 hours

```text
transaction count
total payment amount
average transaction amount
maximum transaction amount
```

### Merchant — 5 minutes

```text
transaction velocity
payment volume
average transaction amount
maximum transaction amount
approximate unique customers
high-risk-customer transaction count
```

Spark uses update output mode, so Kafka can contain multiple versions of the same logical metric window.

Snowflake SILVER later collapses these updates into the most recent state.

---

# 8. Kafka Connect → Snowflake

Kafka Connect runs in Docker alongside Kafka.

The Snowflake Kafka Connector consumes analytical topics and loads them through Snowpipe Streaming.

Example mappings:

```text
transactions.enriched
    → RAW_TRANSACTIONS

customer.metrics.5m
    → RAW_CUSTOMER_METRICS_5M

customer.metrics.1h
    → RAW_CUSTOMER_METRICS_1H

customer.metrics.24h
    → RAW_CUSTOMER_METRICS_24H

merchant.metrics.5m
    → RAW_MERCHANT_METRICS_5M

transactions.dlq
    → RAW_DLQ_EVENTS

transactions.late
    → RAW_LATE_TRANSACTIONS
```

Authentication uses Snowflake key-pair/JWT authentication rather than storing user passwords.

---

# 9. Snowflake RAW Layer

RAW tables preserve Kafka events in semi-structured form.

Typical schema:

```text
RECORD_CONTENT VARIANT
RECORD_METADATA VARIANT
```

`RECORD_CONTENT` contains the event payload.

`RECORD_METADATA` preserves Kafka information such as:

```text
topic
partition
offset
key
connector ingestion timestamp
```

RAW is treated as an append-only audit layer.

No business transformations are performed directly against incoming records.

---

# 10. Snowflake SILVER Layer

The SILVER layer provides strongly typed, analytics-ready tables.

Examples:

```text
SILVER_TRANSACTIONS
SILVER_CUSTOMER_METRICS_5M
SILVER_CUSTOMER_METRICS_1H
SILVER_CUSTOMER_METRICS_24H
SILVER_MERCHANT_METRICS_5M
SILVER_DLQ_EVENTS
SILVER_LATE_TRANSACTIONS
```

Transformations include:

```text
JSON flattening
strong type conversion
transaction deduplication
metric version collapsing
Kafka metadata preservation
lineage retention
```

`TRY_TO_*` conversion functions are used so malformed warehouse values can be identified without failing entire transformation jobs.

---

# 11. Incremental RAW → SILVER Processing

The initial historical SILVER load is performed using batch SQL.

Continuous processing uses:

```text
Snowflake RAW
    ↓
Append-only Stream
    ↓
Triggered Task
    ↓
MERGE
    ↓
SILVER
```

A separate Snowflake Stream tracks changes for each RAW table.

Triggered Tasks execute only when a stream contains data using:

```sql
SYSTEM$STREAM_HAS_DATA(...)
```

Tasks perform deterministic `MERGE` operations rather than rebuilding SILVER from the full RAW dataset.

For example:

```text
17 new RAW records
       ↓
17 stream changes
       ↓
MERGE affected business keys
       ↓
stream offset advances
```

This keeps continuous warehouse processing incremental and idempotent.

---

# 12. Customer Mart

The Customer Mart maintains one analytical profile per customer.

Example metrics include:

```text
transaction count
total payment amount
average payment amount
maximum payment amount
unique merchants
out-of-state transactions
average distance from home
maximum distance from home
first transaction timestamp
last transaction timestamp
customer segment
customer risk level
```

This table can support customer behavior analytics and downstream risk systems.

---

# 13. Merchant Mart

The Merchant Mart maintains merchant-level behavior.

Example metrics include:

```text
transaction count
gross payment volume
average transaction amount
maximum transaction amount
unique customers
high-risk-customer transactions
out-of-state transactions
merchant category
merchant risk level
```

---

# 14. Payment Risk Mart

The project deliberately separates **risk engineering from fraud prediction**.

The Payment Risk Mart generates interpretable transaction-level signals including:

```text
high-value payment
out-of-state activity
distance anomaly
high-risk customer
high-risk merchant
arrival latency
```

These signals contribute to a transparent heuristic:

```text
RISK_SCORE = 0–100
```

with tiers:

```text
LOW
MEDIUM
HIGH
```

The score is a rule-based analytical signal and should not be interpreted as a calibrated probability of fraud.

A production extension could replace or complement this score with a supervised ML fraud model.

---

# Reliability and Correctness

Several reliability controls are implemented throughout the pipeline.

## Kafka

```text
acks=all
partition-aware processing
consumer offsets
separate DLQ and late-event topics
```

## Spark

```text
explicit schemas
checkpoint recovery
event-time processing
watermarking
stateful deduplication
late-event routing
```

## Warehouse

```text
append-only RAW
Kafka lineage
Snowflake Streams
deterministic MERGE
business-key deduplication
metric-version resolution
incremental processing
```

The project intentionally avoids claiming absolute end-to-end exactly-once semantics.

Instead, correctness is achieved through:

```text
at-least-once delivery
+
stable business keys
+
stateful streaming deduplication
+
idempotent warehouse MERGE
```

---

# Data Lineage

A transaction can be traced through multiple stages.

```text
Original Kafka topic / partition / offset
        ↓
Validation lineage
        ↓
Deduplication lineage
        ↓
Enrichment lineage
        ↓
Snowflake Kafka metadata
        ↓
SILVER transaction
```

This provides auditability across the end-to-end pipeline.

---

## Environment Configuration

Copy the template and configure your local settings before running Kafka, Spark, or Snowflake:

```bash
cp .env.example .env
```

On Windows PowerShell:

```powershell
Copy-Item .env.example .env
```

All Spark streaming scripts and the payment simulator read configuration from environment variables (`KAFKA_BOOTSTRAP_SERVERS`, topic names, `SPARK_WATERMARK_DELAY`, `SPARK_CHECKPOINT_ROOT`, reference file paths) with local defaults.

Private credentials (`.env`, `secrets/`, `*.p8`, `*.pem`, `*.key`, and `connector/snowflake-sink.json`) are excluded via `.gitignore` and must never be committed.

---

## Live Analytics Dashboard (Local & Render)

Because the full Kafka + Spark + Snowflake stack requires multi-service infrastructure, the project includes a self-contained **FastAPI + Chart.js live dashboard** (`dashboard/`) that loads the repository's real 1,000 customers and 250 merchants and executes the same validation, deduplication, late-event SLA, clamped Haversine enrichment, and explainable 0–100 risk-scoring logic in real time.

Run it locally:

```bash
pip install -r requirements-web.txt
uvicorn dashboard.app:app --reload --port 8000
```

Open `http://localhost:8000` (interactive OpenAPI docs at `/docs`, CSV export at `/api/export/risk.csv`).

### Deploy on Render

This repository ships with [`render.yaml`](render.yaml) and [`Procfile`](Procfile) for one-click deployment on Render's free web tier:

1. In Render, choose **New → Blueprint** (or **New → Web Service**) and connect this GitHub repository.
2. Render automatically detects `render.yaml`, installs `requirements-web.txt`, and runs:
   ```text
   uvicorn dashboard.app:app --host 0.0.0.0 --port $PORT
   ```
3. Health checks run against `/api/health`.

---

## Testing & Continuous Integration

Run the unit tests locally (no Kafka/Spark cluster required):

```bash
python -m unittest discover -s tests -v
```

GitHub Actions (`.github/workflows/ci.yml`) automatically runs Python syntax checks, JSON config validation, unit tests, and a secret-hygiene check on every push and pull request.

---

## Running the Full Streaming Pipeline

## Prerequisites

Install:

```text
Docker Desktop
Python 3.11+
Java 17
Snowflake CLI
```

A Snowflake account is required for warehouse integration.

---

## Python Environment

Create a virtual environment:

```bash
python3 -m venv .venv

source .venv/bin/activate

pip install -r requirements.txt
```

---

## Start Kafka and Kafka Connect

```bash
docker compose up -d --build
```

Verify:

```bash
docker compose ps
```

Expected services:

```text
payment-kafka
payment-kafka-connect
```

---

## Create Kafka Topics

Linux / macOS / Git Bash:

```bash
chmod +x scripts/create_topics.sh

./scripts/create_topics.sh
```

Windows PowerShell:

```powershell
.\scripts\create_topics.ps1
```

---

## Generate Reference Data

```bash
python producer/customer_generator.py

python producer/merchant_generator.py
```

---

## Start Spark Validation

```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9 \
  spark/validation_stream.py
```

---

## Start Stateful Processing

```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9 \
  spark/stateful_processing.py
```

---

## Start Enrichment

```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9 \
  spark/enrichment_stream.py
```

---

## Start Velocity Processing

```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9 \
  spark/velocity_stream.py
```

---

## Generate Transactions

For a bounded test:

```bash
python producer/payment_simulator.py \
  --rate 10 \
  --count 500
```

For continuous simulation:

```bash
python producer/payment_simulator.py \
  --rate 20
```

---

# Snowflake Setup

Run the initial Snowflake infrastructure:

```bash
snow sql \
  -c payment_admin \
  -f snowflake/setup.sql
```

Create the initial SILVER baseline:

```bash
snow sql \
  -c payment_admin \
  --role PAYMENT_ANALYTICS_ROLE \
  --warehouse PAYMENT_ANALYTICS_WH \
  -f snowflake/silver.sql
```

Enable incremental processing:

```bash
snow sql \
  -c payment_admin \
  --role PAYMENT_ANALYTICS_ROLE \
  -f snowflake/streams.sql
```

Create incremental tasks:

```bash
snow sql \
  -c payment_admin \
  --role PAYMENT_ANALYTICS_ROLE \
  --warehouse PAYMENT_ANALYTICS_WH \
  -f snowflake/incremental_silver_tasks.sql
```

Create analytics marts:

```bash
snow sql \
  -c payment_admin \
  --role PAYMENT_ANALYTICS_ROLE \
  --warehouse PAYMENT_ANALYTICS_WH \
  -f snowflake/marts.sql
```

---

# Example Analytics

## Highest-value customers

```sql
SELECT
    CUSTOMER_ID,
    TRANSACTION_COUNT,
    TOTAL_PAYMENT_AMOUNT,
    AVG_PAYMENT_AMOUNT,
    UNIQUE_MERCHANTS
FROM PAYMENT_INTELLIGENCE.MARTS.MART_CUSTOMER_PROFILE
ORDER BY TOTAL_PAYMENT_AMOUNT DESC
LIMIT 20;
```

## Highest-volume merchants

```sql
SELECT
    MERCHANT_ID,
    MERCHANT_NAME,
    MERCHANT_CATEGORY,
    TRANSACTION_COUNT,
    GROSS_PAYMENT_VOLUME,
    UNIQUE_CUSTOMERS
FROM PAYMENT_INTELLIGENCE.MARTS.MART_MERCHANT_PROFILE
ORDER BY GROSS_PAYMENT_VOLUME DESC
LIMIT 20;
```

## High-risk transactions

```sql
SELECT
    TRANSACTION_ID,
    CUSTOMER_ID,
    MERCHANT_ID,
    AMOUNT,
    RISK_SCORE,
    RISK_TIER,
    EVENT_TIME
FROM PAYMENT_INTELLIGENCE.MARTS.MART_PAYMENT_RISK
WHERE RISK_TIER = 'HIGH'
ORDER BY RISK_SCORE DESC;
```

---

# Data Quality Checks

Transaction uniqueness:

```sql
SELECT
    TRANSACTION_ID,
    COUNT(*)
FROM PAYMENT_INTELLIGENCE.SILVER.SILVER_TRANSACTIONS
GROUP BY TRANSACTION_ID
HAVING COUNT(*) > 1;
```

Expected result:

```text
0 rows
```

Required field validation:

```sql
SELECT COUNT(*) AS INVALID_ROWS
FROM PAYMENT_INTELLIGENCE.SILVER.SILVER_TRANSACTIONS
WHERE TRANSACTION_ID IS NULL
   OR CUSTOMER_ID IS NULL
   OR MERCHANT_ID IS NULL
   OR AMOUNT IS NULL
   OR AMOUNT <= 0
   OR EVENT_TIME IS NULL;
```

RAW vs SILVER reconciliation:

```sql
SELECT
    COUNT(*) AS RAW_ROWS,
    COUNT(
        DISTINCT RECORD_CONTENT:transaction_id::STRING
    ) AS RAW_DISTINCT_TRANSACTIONS
FROM PAYMENT_INTELLIGENCE.RAW.RAW_TRANSACTIONS;
```

```sql
SELECT COUNT(*) AS SILVER_ROWS
FROM PAYMENT_INTELLIGENCE.SILVER.SILVER_TRANSACTIONS;
```

---

# Failure Scenarios Tested

The project is designed to test more than successful processing.

Examples include:

```text
malformed JSON
negative amounts
missing business identifiers
duplicate transaction IDs
late-arriving transactions
unknown customer references
unknown merchant references
Spark process restart
Spark checkpoint recovery
Kafka backlog replay
repeated metric updates
Kafka → Snowflake at-least-once delivery
warehouse deduplication
```

---

# Key Engineering Decisions

### Event time over processing time

Financial events may arrive late or out of order. Windowing and lateness decisions therefore use transaction event time rather than only system processing time.

### Separate DLQ and late-event streams

Invalid data and late data represent different business conditions.

```text
DLQ
=
invalid / unusable

Late
=
valid but outside real-time SLA
```

### Preserve RAW

RAW data is kept append-only so transformations can be rebuilt, debugged, or audited later.

### Deduplicate twice

Spark handles real-time duplicates.

Snowflake SILVER provides a second idempotency boundary against replay or at-least-once delivery.

### Incremental warehouse processing

Snowflake Streams and triggered Tasks prevent continuous full-table rebuilds.

### Explainable risk signals

The initial risk layer is deliberately rule-based and interpretable instead of presenting a synthetic ML score as fraud probability.

---

# Future Improvements

Possible extensions include:

- Historical backfill and replay workflow
- Schema Registry / Avro or Protobuf
- Kafka multi-broker cluster
- Infrastructure as Code
- CI/CD integration
- dbt models and tests
- Great Expectations or Soda data-quality monitoring
- Prometheus / Grafana observability
- Snowflake cost monitoring
- Slowly Changing Dimensions
- Feature store integration
- Supervised fraud-detection model
- SHAP-based model explanations
- Model monitoring and drift detection
- Real-time dashboard
- Cloud deployment using AWS or GCP

---

# Project Goal

The goal of this project is to demonstrate how a modern streaming data platform can handle:

```text
high-volume event ingestion
stream processing
stateful computation
late and duplicate data
reference enrichment
real-time metrics
warehouse ingestion
incremental transformation
data quality
lineage
analytical serving
```

using technologies commonly found in modern production Data Engineering systems.

---

## Author

Maintained by **Rajashekar Lavudiya** ([@Lavudiyarajashekar](https://github.com/Lavudiyarajashekar)) as a production-style Data Engineering portfolio project focused on **Kafka, Spark Structured Streaming, Snowflake, streaming reliability, incremental processing, and real-time analytics**.
