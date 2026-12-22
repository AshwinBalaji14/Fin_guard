<div align="center">

<h1>FinGuard — Real-Time Credit Card Fraud Detection Pipeline</h1>

<p>
  <strong>A production-grade, real-time streaming data pipeline that detects credit card fraud in seconds using Confluent Kafka, Databricks Spark Structured Streaming, Delta Lake, and PostgreSQL — processing thousands of transactions per second through a Medallion Architecture with stream-stream joins, watermark-based state management, and automated fraud alerting.</strong>
</p>

<p>
  <img src="https://img.shields.io/badge/Python-3.12-3776AB?style=for-the-badge&logo=python&logoColor=white" />
  <img src="https://img.shields.io/badge/Apache%20Kafka-Confluent%20Cloud-231F20?style=for-the-badge&logo=apachekafka&logoColor=white" />
  <img src="https://img.shields.io/badge/Databricks-Lakeflow%20Pipelines-FF3621?style=for-the-badge&logo=databricks&logoColor=white" />
  <img src="https://img.shields.io/badge/Delta%20Lake-Medallion%20Architecture-00A98F?style=for-the-badge&logo=delta&logoColor=white" />
  <img src="https://img.shields.io/badge/PostgreSQL-Neon%20Cloud-4169E1?style=for-the-badge&logo=postgresql&logoColor=white" />
</p>

</div>

---

## Architecture Overview

![High-Level Architecture](docs/images/01_high_level_architecture.png)

FinGuard processes **real-time credit card transactions** through a fully streaming pipeline:

1. **Python producers** generate realistic transaction data and publish to Confluent Kafka
2. **Databricks Spark Structured Streaming** ingests from Kafka in real time
3. Data flows through **Bronze → Silver → Gold** (Medallion Architecture) on Delta Lake
4. **Stream-stream joins** with watermarks match transactions against fraud watchlists
5. **Automated alerts** trigger when high-value or watchlisted card transactions are detected

---

## Technology Stack

![Technology Stack](docs/images/08_technology_stack.png)

| Layer | Technology | Purpose |
|---|---|---|
| **Transaction Simulator** | Python 3.12, `confluent-kafka`, `faker`, `numpy`, `pandas` | Generates realistic credit card transactions with fraud scoring |
| **Message Broker** | Confluent Cloud Kafka (SASL/SSL, GCP Asia South-2) | Managed Kafka cluster for high-throughput streaming |
| **Stream Processing** | Databricks, PySpark Structured Streaming | Real-time data transformation and joins |
| **Batch Ingestion** | Lakeflow Connect (CDC from PostgreSQL) | Incremental change data capture for customer master data |
| **File Ingestion** | Databricks Autoloader (`cloudFiles`) | Auto-discovery of new fraud watchlist JSON files |
| **Pipeline Orchestration** | Lakeflow (Spark Declarative Pipelines) | `@dp.table` decorators for declarative pipeline DAG |
| **Storage** | Delta Lake (ACID, time-travel, schema enforcement) | Medallion architecture with schema evolution |
| **Governance** | Unity Catalog, Databricks Secret Scopes | Centralized metadata, secure credential management |
| **Customer Database** | PostgreSQL on Neon Cloud | Serverless Postgres for customer reference data with CDC |

---

## Three Ingestion Patterns

![Ingestion Patterns](docs/images/05_ingestion_patterns.png)

This pipeline uses **three distinct ingestion methods**, each chosen for its data source characteristics:

| Pattern | Source | Method | Trigger |
|---|---|---|---|
| **Kafka Structured Streaming** | Credit card transactions (Python producer) | `spark.readStream.format("kafka")` with SASL_SSL | Continuous micro-batch |
| **Databricks Autoloader** | Fraud watchlist (JSON files in Volume) | `spark.readStream.format("cloudFiles")` | File arrival |
| **Lakeflow Connect CDC** | Customer master (PostgreSQL on Neon) | Incremental CDC on `update_timestamp` | Scheduled refresh |

---

## Kafka Producer Architecture

![Kafka Producer Architecture](docs/images/02_kafka_producer_architecture.png)

**Confluent Cloud — live transaction message on Kafka topic:**

![Confluent Cloud Kafka Topic](docs/images/kafka_topic_screenshot.png)

The `kafka_producer/` module is a self-contained Python application that generates realistic credit card transactions:

**Data Generation:**
- **1,000 customers** — faker (en_IN), Luhn-valid card numbers, 4 segments (Regular/Gold/Platinum/Corporate)
- **200 merchants** — 12 categories (Grocery, Fuel, Restaurant, Hotel, Electronics, etc.), risk levels, blacklist flags
- **Profile-driven transactions** — amount distributions vary by customer segment and merchant category

**Three Producer Modes:**

| Producer | Behavior | Purpose |
|---|---|---|
| `producer_normal.py` | Continuous stream, amounts < 100K | Baseline transaction flow |
| `producer_fraud_transaction.py` | Forced high-value (amount > 100K) | Triggers `high_value_transactions_alert` |
| `producer_fraud_card.py` | Uses specific watchlisted card number | Triggers `fraud_card_alert` via stream-stream join |

---

## Fraud Scoring Engine

![Fraud Scoring Engine](docs/images/06_fraud_scoring_engine.png)

Each transaction is evaluated against **8 fraud signal types** with weighted scoring:

| Signal | Weight | Trigger Condition |
|---|---|---|
| `BLACKLISTED_MERCHANT` | +60 | Merchant flagged as blacklisted |
| `IMPOSSIBLE_TRAVEL` | +50 | Delhi → London within 20 minutes |
| `VELOCITY_FRAUD` | +45 | 5+ transactions in 30 seconds |
| `HIGH_VALUE_TRANSACTION` | +40 | Amount exceeds 1,00,000 INR |
| `CARD_TESTING` | +30 | 3+ micro-transactions (5-20 INR) in 60 seconds |
| `HIGH_RISK_MERCHANT` | +25 | Merchant risk level = HIGH |
| `INTERNATIONAL_TRANSACTION` | +25 | Cross-border transaction |
| `NEW_DEVICE` | +20 | Unknown/untrusted device ID |

The fraud score is **stripped before publishing to Kafka** — the producer doesn't expose fraud signals downstream. Detection happens entirely in the Gold layer through streaming joins.

---

## Medallion Architecture

![Medallion Architecture](docs/images/03_medallion_architecture.png)

**Lakeflow Declarative Pipeline — full DAG graph with all streaming tables:**

![Lakeflow Pipeline DAG](docs/images/pipeline_dag_screenshot.png)

**Lakeflow Connect — CDC ingestion pipeline from PostgreSQL:**

![Lakeflow Connect CDC Pipeline](docs/images/cdc_pipeline_screenshot.png)

### Bronze Layer (Raw Landing)

| Table | Source | Method |
|---|---|---|
| `bronze.transactions` | Kafka topic `Credit_card_Transactaion` | Spark Structured Streaming |
| `bronze.customers` | PostgreSQL `public.customers` | Lakeflow Connect (CDC) |
| `bronze.fraud_watchlist` | JSON files in Databricks Volume | Autoloader (`cloudFiles`) |

Raw data stored with full audit trail: Kafka metadata (topic, partition, offset, timestamp), source file paths, and ingestion timestamps.

### Silver Layer (Cleaned & Validated)

**Transactions** — `from_json()` schema parsing with 5 data quality expectations:
```python
@dp.expect_or_drop("valid_transaction_id", "transaction_id IS NOT NULL")
@dp.expect_or_drop("valid_customer_id",    "customer_id IS NOT NULL")
@dp.expect_or_drop("valid_card_number",    "card_number IS NOT NULL")
@dp.expect_or_drop("valid_merchant_id",    "merchant_id IS NOT NULL")
@dp.expect("valid_amount", "amount > 0")   # log violation but keep the row
```

**Customers** — Type-cast `account_open_date` string → date, validate `customer_id IS NOT NULL`

**Fraud Watchlist** — Normalize to uppercase (`watchlist_id`, `entity_id`, `risk_level`, `action`), parse `effective_from` timestamp

### Gold Layer (Alerts & Analytics)

Four output tables combining stream-static joins, stream-stream joins, and window aggregations.

---

## Gold Layer — Streaming Joins & Windows

![Gold Layer Streaming Joins](docs/images/04_gold_streaming_joins.png)

### Alert 1: High-Value Transaction Alert (Stream-Static Join)

```
silver.transactions (STREAMING) × silver.customers (STATIC)
  → LEFT JOIN on customer_id
  → FILTER: amount > transaction_limit
  → gold.high_value_transactions_alert
```

Each alert includes: `alert_id`, customer email, full name, transaction amount, configured limit, merchant details, and geographic data.

### Alert 2: Fraud Card Watchlist Alert (Stream-Stream Join)

```
silver.transactions (STREAMING, watermark 5 min) × silver.fraud_watchlist (STREAMING, watermark 5 min)
  → INNER JOIN: card_number = entity_id
  → Enriched with customer data via LEFT JOIN
  → gold.fraud_card_alert
```

**Watermarks** on both streams prevent unbounded state growth. The 5-minute threshold balances correctness (accepting slightly late data) against memory efficiency.

### Window Aggregations

| Table | Window Type | Parameters | Use Case |
|---|---|---|---|
| `transaciton_count_by_minute` | Tumbling | 1-minute fixed window | Periodic transaction volume |
| `transaciton_count_by_minute_sliding_window` | Sliding | 5-min window, 1-min slide | Continuous trend monitoring |

---

## Data Quality & Governance

![Data Quality & Governance](docs/images/07_data_quality_governance.png)

| Feature | Implementation |
|---|---|
| **Data Quality** | `@dp.expect_or_drop` drops rows failing validation; `@dp.expect` logs violations without dropping |
| **Unity Catalog** | Centralized metadata under catalog `finguard_de_2` with schemas: `bronze`, `silver`, `gold`, `source` |
| **Secret Management** | Kafka credentials stored in Databricks Secret Scope (`finguard-scope`), never hardcoded |
| **Delta Lake** | ACID transactions, schema enforcement, time travel for auditing |
| **Lakeflow Pipelines** | Declarative `@dp.table` decorators with automatic dependency tracking |

---

## Repository Structure

```
finguard_project/
├── README.md
├── pyproject.toml                         # Python project configuration (uv)
├── main.py                                # Entry point
├── .env.example                           # Kafka credentials template
│
├── kafka_producer/                        # Transaction simulator (Python)
│   ├── config.py                          # Settings from .env
│   ├── models.py                          # Customer, Merchant, Transaction dataclasses
│   ├── customer_generator.py              # 1000 Indian customers (faker en_IN)
│   ├── merchant_generator.py              # 200 merchants across 12 categories
│   ├── transaction_generator.py           # Profile-driven transaction simulation
│   ├── fraud_engine.py                    # 8-signal fraud scoring engine
│   ├── producer_normal.py                 # Continuous normal transaction stream
│   ├── producer_fraud_transaction.py      # High-value fraud transactions
│   ├── producer_fraud_card.py             # Watchlisted card fraud transactions
│   ├── consumer.py                        # Kafka consumer for verification
│   ├── utils.py                           # Shared helpers
│   ├── update_csv_email.py                # Utility to populate email column
│   ├── requirements.txt
│   └── data/                              # Generated CSV datasets
│
├── Fin_guard/                             # Databricks workspace (exported notebooks)
│   └── Fin_guard/
│       ├── 01_kafka_streaming_test.py     # Kafka connectivity verification
│       ├── 02_Setup_Secret_Scope.py       # Databricks secret scope setup
│       ├── 03_Autoloader.py               # Autoloader verification notebook
│       ├── Fraud_watchlist_file_generation/
│       │   ├── Fraud_file_genrartion.py   # Writes watchlist CSV rows as JSON files
│       │   └── fraud_watchlist.csv        # 341 fraud watchlist entries
│       └── transformations/
│           ├── bronze/
│           │   ├── Transaction.py         # Kafka → bronze.transactions
│           │   └── fraud_watchlist_bronze.py  # Autoloader → bronze.fraud_watchlist
│           ├── silver/
│           │   ├── Silver_transaction.py  # JSON parsing + quality checks
│           │   ├── customer_silver.py     # Type casting + validation
│           │   └── fraud_watchlist_silver.py  # Normalize + parse timestamps
│           └── gold/
│               ├── high_value_transactions_alert.py  # Stream-static join
│               ├── fraud_card_alert.py               # Stream-stream join
│               ├── transaciton_count_by_minute.py    # Tumbling window
│               └── transaciton_count_by_minute_sliding_window.py  # Sliding window
│
├── postgres sql/                          # PostgreSQL schema + data scripts
│   ├── customers_historic.sql             # Bulk INSERT of 1000 customers
│   └── customers_incremental.sql          # INSERT + UPDATE for CDC testing
│
├── Notes/                                 # Reference screenshots
│   └── refernce image/                    # Databricks pipeline + Confluent Cloud screenshots
│
└── docs/
    ├── images/                            # Architecture diagrams (PNG)
    └── interview-prep-qa.md               # Interview preparation Q&A
```

---

## How to Run

### Prerequisites

- Python 3.12+, [`uv`](https://docs.astral.sh/uv/) (or pip)
- [Confluent Cloud](https://confluent.io) account with Kafka cluster
- Databricks workspace
- [Neon](https://neon.tech) PostgreSQL database (for customer CDC)

### 1. Clone and configure

```bash
git clone https://github.com/AshwinBalaji14/Fin_guard.git
cd Fin_guard
cp .env.example .env
# Edit .env with your Confluent Kafka credentials
```

### 2. Install dependencies

```bash
uv sync
# Or: cd kafka_producer && pip install -r requirements.txt
```

### 3. Run the producers

```bash
cd kafka_producer
python producer_normal.py          # Continuous transaction stream
python producer_fraud_transaction.py   # One-shot: high-value fraud
python producer_fraud_card.py          # One-shot: watchlisted card
```

### 4. Databricks setup

1. Upload `Fin_guard/Fin_guard/` to your Databricks workspace
2. Run `02_Setup_Secret_Scope.py` with your Kafka credentials
3. Create a Lakeflow Pipeline referencing all files in `transformations/`
4. Start the pipeline — data flows Bronze → Silver → Gold in real time

---

## Resume Summary

> Designed and built FinGuard, a real-time credit card fraud detection pipeline processing thousands of transactions per second. Implemented three ingestion patterns — Kafka Structured Streaming, Databricks Autoloader, and Lakeflow Connect CDC — feeding a Medallion Architecture (Bronze/Silver/Gold) on Delta Lake. Built stream-stream joins with watermark-based state management for fraud watchlist matching, stream-static joins for high-value transaction alerting, and tumbling/sliding window aggregations for real-time transaction volume monitoring. Enforced data quality using declarative expectations (`@dp.expect_or_drop`) and secured credentials through Databricks Secret Scopes under Unity Catalog governance.

---

**Author:** Ashwin Balaji
**Documentation:** [Full PDF](docs/FinGuard-Pipeline-Documentation.pdf) | [Interview Q&A](docs/interview-prep-qa.md)
</div>
