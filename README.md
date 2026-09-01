<div align="center">

<h1>🛡️ FinGuard — Real-Time Credit Card Fraud Detection Pipeline</h1>

<p>
  <strong>A hands-on Data Engineering learning project that simulates a production-grade, real-time fraud detection platform for a fictional bank — built end-to-end using Confluent Kafka, Databricks, PySpark Structured Streaming, PostgreSQL, and Delta Lake.</strong>
</p>

<p>
  <img src="https://img.shields.io/badge/Python-3.12-3776AB?style=for-the-badge&logo=python&logoColor=white" />
  <img src="https://img.shields.io/badge/Apache%20Kafka-Confluent%20Cloud-231F20?style=for-the-badge&logo=apachekafka&logoColor=white" />
  <img src="https://img.shields.io/badge/Databricks-Lakeflow%20Pipelines-FF3621?style=for-the-badge&logo=databricks&logoColor=white" />
  <img src="https://img.shields.io/badge/Delta%20Lake-Medallion%20Architecture-00A98F?style=for-the-badge&logo=delta&logoColor=white" />
  <img src="https://img.shields.io/badge/PostgreSQL-Neon%20Cloud-4169E1?style=for-the-badge&logo=postgresql&logoColor=white" />
</p>

<p>
  <a href="https://github.com/AshwinBalaji14">⭐ Star this repo</a> &nbsp;|&nbsp;
  <a href="#-project-walkthrough-step-by-step">📖 Read the Walkthrough</a> &nbsp;|&nbsp;
  <a href="#-what-i-learned">🎓 What I Learned</a>
</p>

</div>

---

## 📋 Table of Contents

- [Project Overview](#-project-overview)
- [Use Case — FinGuard Bank](#-use-case--finguard-bank)
- [Architecture](#-architecture)
- [Technology Stack](#-technology-stack)
- [Repository Structure](#-repository-structure)
- [Project Walkthrough (Step-by-Step)](#-project-walkthrough-step-by-step)
  - [Phase 1 – Kafka Producer (Transaction Simulator)](#phase-1--kafka-producer-transaction-simulator)
  - [Phase 2 – Confluent Cloud Setup](#phase-2--confluent-cloud-setup)
  - [Phase 3 – Databricks Setup & Secret Scope](#phase-3--databricks-setup--secret-scope)
  - [Phase 4 – Bronze Layer (Raw Ingestion)](#phase-4--bronze-layer-raw-ingestion)
  - [Phase 5 – PostgreSQL Customer Data & Batch Ingestion](#phase-5--postgresql-customer-data--batch-ingestion)
  - [Phase 6 – Silver Layer (Cleaned & Validated Data)](#phase-6--silver-layer-cleaned--validated-data)
  - [Phase 7 – Fraud Watchlist via Databricks Autoloader](#phase-7--fraud-watchlist-via-databricks-autoloader)
  - [Phase 8 – Gold Layer (Fraud Alerts & Analytics)](#phase-8--gold-layer-fraud-alerts--analytics)
  - [Phase 9 – Streaming Windows & Watermarking](#phase-9--streaming-windows--watermarking)
- [What I Learned](#-what-i-learned)
- [How to Run Locally](#-how-to-run-locally)

---

## 🔍 Project Overview

FinGuard is a **real-time streaming data pipeline** built as a learning project to understand modern data engineering concepts end-to-end. The system:

1. **Simulates** thousands of credit card transactions per second using a Python producer
2. **Streams** them via Confluent Cloud Kafka into Databricks
3. **Processes** the data through a Medallion Architecture (Bronze → Silver → Gold)
4. **Detects** fraud in real time using streaming joins, watchlists, and alert rules
5. **Enriches** transactions with customer reference data from PostgreSQL (Neon Cloud)

This project was built **step-by-step as a learning exercise** — every phase is documented with what was built, why, and what was learned.

---

## 🏦 Use Case — FinGuard Bank

![FinGuard Use Case](Notes/refernce%20image/Screenshot%202026-08-28%20120034.png)

**Background:** FinGuard Bank processes millions of credit card transactions daily across ATMs, POS terminals, and online payment gateways. The bank receives continuous fraud intelligence from internal fraud teams and external security partners. Delayed fraud detection results in significant financial losses and poor customer experience.

**Problem:**
- Fraudulent transactions must be identified within **seconds**
- Fraud indicators arrive from **multiple sources** — live transactions, fraud watchlists, and customer master data
- **Traditional batch processing cannot react quickly enough** to prevent fraudulent activities

**Solution Approach:**
- Ingest real-time credit card transactions from Kafka using Managed Streaming Pipelines
- Continuously process fraud watchlist updates from JSON files and enrich transactions with customer and merchant reference data
- Apply streaming joins, window-based analytics, and fraud detection rules to generate real-time alerts and operational dashboards

---

## 🏗️ Architecture

![FinGuard Architecture](Notes/refernce%20image/Screenshot%202026-09-01%20120046.png)

The architecture follows a **Medallion (Bronze → Silver → Gold)** pattern on Delta Lake, with two ingestion paths:

| Ingestion Type | Source | Method |
|---|---|---|
| **Streaming** | Confluent Kafka (credit card transactions) | Spark Structured Streaming |
| **Streaming** | JSON files (fraud watchlist) | Databricks Autoloader (`cloudFiles`) |
| **Batch** | PostgreSQL on Neon Cloud (customer master data) | Lakeflow Connect (incremental CDC) |

```
Confluent Kafka ──► Spark Streaming ──►  BRONZE  ──►  SILVER  ──►  GOLD
                                          (raw)     (cleaned)   (alerts)
JSON Files ──────► Autoloader ──────►  BRONZE  ──►  SILVER  ──►  GOLD

PostgreSQL ──────► Lakeflow Connect ─► BRONZE  ──►  SILVER  ──►  GOLD
```

### Databricks Catalog Structure (`finguard_de_2`)

```
finguard_de_2
├── bronze/
│   ├── transactions          ← Raw Kafka stream (JSON string)
│   ├── customers             ← Raw customer data from PostgreSQL
│   └── fraud_watchlist       ← Raw watchlist records from JSON files
│
├── silver/
│   ├── transactions          ← Parsed, typed, validated transactions
│   ├── customers             ← Clean customer master data
│   └── fraud_watchlist       ← Normalized watchlist entries
│
└── gold/
    ├── high_value_transactions_alert                   ← Transactions exceeding customer limit
    ├── fraud_card_alert                                ← Watchlist card number match alerts
    ├── transaciton_count_by_minute                     ← Tumbling window (1-min aggregation)
    └── transaciton_count_by_minute_sliding_window      ← Sliding window (5min/1min)
```

---

## 🛠️ Technology Stack

| Component | Technology |
|---|---|
| **Transaction Simulator** | Python 3.12, `confluent-kafka`, `faker`, `pandas`, `numpy` |
| **Message Broker** | Confluent Cloud Kafka (SASL/SSL, GCP Asia South-2) |
| **Stream Processing** | Databricks, PySpark Structured Streaming |
| **Batch Ingestion** | Lakeflow Connect (CDC from PostgreSQL) |
| **File Ingestion** | Databricks Autoloader (`cloudFiles`) |
| **Pipeline Orchestration** | Lakeflow (Spark Declarative Pipelines) |
| **Storage Format** | Delta Lake (ACID, time-travel, schema enforcement) |
| **Data Governance** | Unity Catalog |
| **Customer Database** | PostgreSQL on Neon Cloud |
| **Secret Management** | Databricks Secret Scopes |
| **Dependency Management** | `uv` + `pyproject.toml` |

---

## 📁 Repository Structure

```
DE_2/
├── README.md                              ← You are here
├── pyproject.toml                         ← Python project deps (uv)
├── main.py                                ← Entry point
├── .env                                   ← Kafka credentials (not committed)
│
├── kafka_producer/                        ← Python transaction simulator
│   ├── config.py                          ← Settings loaded from .env
│   ├── models.py                          ← Customer, Merchant, Transaction dataclasses
│   ├── customer_generator.py              ← Generates 1000 realistic Indian customers
│   ├── merchant_generator.py              ← Generates 200 merchants across categories
│   ├── transaction_generator.py           ← Simulates profile-driven transactions
│   ├── fraud_engine.py                    ← Scores transactions for fraud signals
│   ├── producer_normal.py                 ← Streams normal transactions to Kafka
│   ├── producer_fraud_transaction.py      ← Streams high-value fraud transactions
│   ├── producer_fraud_card.py             ← Streams fraud using a specific card number
│   ├── consumer.py                        ← Test consumer to verify Kafka messages
│   ├── update_csv_email.py                ← Utility to add email column to CSVs
│   ├── requirements.txt
│   ├── data/
│   │   ├── customers.csv                  ← Generated customer master
│   │   └── merchants.csv                  ← Generated merchant master
│   └── README.md
│
├── Fin_guard/                             ← Databricks workspace (exported)
│   └── Fin_guard/
│       ├── 01_kafka_streaming_test.py     ← Exploratory: batch + streaming from Kafka
│       ├── 02_Setup_Secret_Scope.py       ← Creates Databricks secret scope for Kafka creds
│       ├── 03_Autoloader.py               ← Exploratory: Autoloader for JSON watchlist
│       ├── Fraud_watchlist_file_generation/
│       │   ├── Fraud_file_genrartion.py   ← Writes watchlist CSV rows as JSON files to Volume
│       │   └── fraud_watchlist.csv        ← Source watchlist data (card numbers, etc.)
│       └── transformations/
│           ├── bronze/
│           │   ├── Transaction.py         ← Kafka → bronze.transactions (streaming)
│           │   └── fraud_watchlist_bronze.py ← JSON Volume → bronze.fraud_watchlist (Autoloader)
│           ├── silver/
│           │   ├── Silver_transaction.py  ← Parse JSON value, type-cast, validate
│           │   ├── customer_silver.py     ← Clean customer fields, cast date types
│           │   └── fraud_watchlist_silver.py ← Normalize watchlist, uppercase fields
│           └── gold/
│               ├── high_value_transactions_alert.py          ← Stream-static join: amount > limit
│               ├── fraud_card_alert.py                       ← Stream-stream join: card on watchlist
│               ├── transaciton_count_by_minute.py            ← Tumbling window aggregation
│               └── transaciton_count_by_minute_sliding_window.py ← Sliding window aggregation
│
├── postgres sql/
│   ├── customers_historic.sql             ← Bulk INSERT of 1000 customers
│   └── customers_incremental.sql          ← Test INSERT + UPDATE for CDC testing
│
└── Notes/
    ├── path.txt                           ← Personal learning notes (step-by-step log)
    ├── cred.txt                           ← Kafka credentials reference
    └── refernce image/                    ← Reference slides and project screenshots
```

---

## 🚀 Project Walkthrough (Step-by-Step)

This section documents exactly how the project was built — from scratch — as a learning journey.

---

### Phase 1 – Kafka Producer (Transaction Simulator)

**Goal:** Build a Python simulator that generates realistic credit card transactions and publishes them to Confluent Kafka.

#### What was built

The `kafka_producer/` module is a fully self-contained Python application:

**`models.py`** — Three core dataclasses:
- `Customer` — 20 fields: demographics, card info, spending preferences, risk score
- `Merchant` — category, location, risk level, blacklist flag
- `Transaction` — full transaction event with fraud scoring metadata

**`customer_generator.py`** — Generates 1,000 realistic Indian customers using `faker (en_IN)`:
- 90% located in major Indian cities (Delhi, Mumbai, Bengaluru, Hyderabad, Chennai, etc.)
- 10% international (London, Dubai, Singapore, New York)
- Customer segments: Regular (60%), Gold (20%), Platinum (10%), Corporate (10%)
- Income ranges and spending limits vary by segment
- Generates Luhn-valid card numbers

**`merchant_generator.py`** — Generates 200 merchants across 12 categories:
- Grocery, Fuel, Restaurant, Hotel, Electronics, Jewellery, ATM, Pharmacy, Shopping, Airline, Entertainment, Travel
- Risk levels: LOW (65%), MEDIUM (25%), HIGH (10%)
- 5% of merchants are blacklisted

**`transaction_generator.py`** — Generates profile-driven transactions:
- Amount distribution follows customer spending patterns (different for Hotels, Electronics, ATMs, etc.)
- Merchant selection is biased by customer segment (Regular → Grocery, Platinum → Hotel/Airline)
- 15% chance of using an unknown (untrusted) device
- International transaction detection based on merchant country vs. customer preferred country

**`fraud_engine.py`** — Scores each transaction for fraud signals:

| Signal | Score Weight | Logic |
|---|---|---|
| `HIGH_VALUE_TRANSACTION` | +40 | Amount > ₹1,00,000 |
| `IMPOSSIBLE_TRAVEL` | +50 | Delhi → London within 20 minutes |
| `NEW_DEVICE` | +20 | Device ID ≠ trusted device |
| `HIGH_RISK_MERCHANT` | +25 | Merchant risk = HIGH |
| `BLACKLISTED_MERCHANT` | +60 | Merchant is blacklisted |
| `INTERNATIONAL_TRANSACTION` | +25 | is_international = true |
| `VELOCITY_FRAUD` | +45 | ≥5 transactions in 30 seconds |
| `CARD_TESTING` | +30 | ≥3 micro-transactions (₹5–₹20) in 60 seconds |

**Three producers:**
- **`producer_normal.py`** — Continuous loop; strips `fraud_score` and `fraud_reason` before publishing (mimics real-world: producer doesn't know if it's fraud)
- **`producer_fraud_transaction.py`** — Forces amount > ₹1,00,001 to trigger high-value alerts
- **`producer_fraud_card.py`** — Uses a specific card number (`5008514036965665`) that is pre-added to the fraud watchlist

#### Sample transaction event published to Kafka

```json
{
  "transaction_id": "TXN181027",
  "customer_id": "CUST000829",
  "card_number": "5584826691362482",
  "merchant_id": "MER0002",
  "merchant_name": "Tasty Table 2",
  "merchant_category": "Restaurant",
  "amount": 71798.18,
  "currency": "INR",
  "transaction_type": "PURCHASE",
  "payment_channel": "INTERNET_BANKING",
  "device_id": "DEV0829",
  "city": "Hyderabad",
  "country": "India",
  "transaction_timestamp": "2026-08-28T10:06:29Z",
  "is_international": false,
  "status": "APPROVED"
}
```

---

### Phase 2 – Confluent Cloud Setup

**Goal:** Set up a managed Kafka cluster and verify the producer is publishing messages.

#### Steps taken

1. Created a free Confluent Cloud account
2. Created a Kafka cluster in **GCP Asia South-2** region
3. Created topic: `Credit_card_Transactaion`
4. Generated API Key and Secret
5. Configured `.env` file in `kafka_producer/` with the credentials
6. Ran `producer_normal.py` and verified messages appear in the Confluent UI

#### Confluent Cloud verification screenshot

![Confluent Cloud — Live messages on topic](Notes/refernce%20image/Screenshot%202026-09-01%20120400.png)

The screenshot shows the Confluent Cloud topic view with a live `TXN181027` message — confirming the producer was working.

---

### Phase 3 – Databricks Setup & Secret Scope

**Goal:** Connect Databricks to the Kafka cluster securely — without hardcoding credentials in notebooks.

#### Concepts learned first

Before building, the streaming concepts were studied:

![Batch vs Streaming Overview](Notes/refernce%20image/Screenshot%202026-08-28%20115232.png)

Key insight: Streaming processes events **continuously** (seconds to milliseconds latency) vs. batch which collects and processes periodically. For fraud detection, streaming is essential.

#### Steps taken

1. Created a Databricks workspace (Free Edition on GCP)
2. Created Unity Catalog: `finguard_de_2`
3. Created schemas: `bronze`, `silver`, `gold`, `source`
4. Created a **Volume** at `/Volumes/finguard_de_2/source/` for file-based ingestion
5. Ran `02_Setup_Secret_Scope.py` notebook to:
   - Create a secret scope: `finguard-scope`
   - Store Kafka connection details as a JSON secret under key `kafka_connection_details`
6. Ran `01_kafka_streaming_test.py` to verify:
   - **Batch read** from Kafka topic (using `spark.read.format("kafka")`)
   - **Streaming read** from Kafka topic (using `spark.readStream.format("kafka")`)
   - Successfully decoded `key` and `value` columns from binary to string

**Key learning:** Kafka messages arrive as binary `key` and `value` columns. The raw `value` is the JSON string of the transaction — it needs to be parsed in the Silver layer.

---

### Phase 4 – Bronze Layer (Raw Ingestion)

**Goal:** Create a Lakeflow (Spark Declarative Pipeline) to continuously ingest raw Kafka data into the Bronze layer.

#### What was built

**`Fin_guard/Fin_guard/transformations/bronze/Transaction.py`**

```python
@dp.table(name="finguard_de_2.bronze.transactions")
def transactions_bronze() -> DataFrame:
    # Reads Kafka credentials from secret scope
    # Reads stream from Kafka topic
    # Stores raw: key, value (JSON string), topic, partition, offset, timestamp, ingestion_timestamp
    return parsed_streaming_df
```

The bronze table stores the **raw, unmodified** Kafka payload. The `value` column is still a JSON string — it is not parsed at this stage. This is intentional: Bronze = raw landing zone, no transformations.

#### Databricks pipeline running

![Databricks Fin_guard Pipeline Running](Notes/refernce%20image/Screenshot%202026-08-31%20121442.png)

The screenshot shows the Databricks Lakeflow pipeline with `Silver_transaction.py` open, and the pipeline graph showing Bronze → Silver flow updating in real time.

---

### Phase 5 – PostgreSQL Customer Data & Batch Ingestion

**Goal:** Set up a customer reference table in PostgreSQL and ingest it into Databricks using batch CDC.

#### Steps taken

1. Created a PostgreSQL database on **Neon Cloud** (serverless Postgres)
2. Created the `customers` table with 22 fields including `update_timestamp` for CDC
3. Bulk-loaded 1,000 customers using `postgres sql/customers_historic.sql`
4. Used `kafka_producer/update_csv_email.py` to add an `email` column to the generated CSV — then bulk-inserted all rows into Postgres
5. Set up **Lakeflow Connect** in Databricks to connect to the Neon Postgres instance:
   - Created an ingestion pipeline: `Fin_guard_customer_ingesion`
   - Source table: `public.customers`
   - Target: `finguard_de_2.bronze.customers`
   - Mode: **Incremental CDC** using `update_timestamp` column
6. Tested the CDC pipeline using `postgres sql/customers_incremental.sql`:
   - **Inserted** 2 new customers → they appeared in bronze
   - **Updated** CUST000001's income and city → the update propagated to bronze

#### Customer table schema

```sql
CREATE TABLE customers (
    customer_id VARCHAR(20) PRIMARY KEY,
    first_name VARCHAR(100), last_name VARCHAR(100),
    gender VARCHAR(10), age INT,
    city VARCHAR(100), state VARCHAR(100), country VARCHAR(100),
    annual_income DECIMAL(15,2), customer_segment VARCHAR(50),
    account_open_date DATE, risk_score INT,
    preferred_spending_min DECIMAL(15,2), preferred_spending_max DECIMAL(15,2),
    preferred_city VARCHAR(100), preferred_country VARCHAR(100),
    trusted_device_id VARCHAR(50), card_number VARCHAR(20),
    card_type VARCHAR(20), email VARCHAR(200),
    transaction_limit BIGINT,
    update_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

#### Lakeflow Connect customer ingestion pipeline

![Lakeflow Connect — Customer Ingestion Pipeline](Notes/refernce%20image/Screenshot%202026-08-31%20135119.png)

---

### Phase 6 – Silver Layer (Cleaned & Validated Data)

**Goal:** Parse, type-cast, and validate the raw Bronze data into clean Silver tables.

#### Transactions Silver — `Silver_transaction.py`

Key steps:
1. Read the raw `value` column (JSON string) from `bronze.transactions`
2. Define a **strict schema** (`StructType`) for all 16 transaction fields
3. Use `F.from_json(col("value"), schema)` to parse the JSON
4. Apply **data quality expectations** using `@dp.expect_or_drop()` — rows that fail validation are silently dropped:

```python
@dp.expect_or_drop("valid_transaction_id", "transaction_id IS NOT NULL")
@dp.expect_or_drop("valid_customer_id",    "customer_id IS NOT NULL")
@dp.expect_or_drop("valid_card_number",    "card_number IS NOT NULL")
@dp.expect_or_drop("valid_merchant_id",    "merchant_id IS NOT NULL")
@dp.expect("valid_amount", "amount > 0")   # log violation but keep the row
```

5. Keep Kafka metadata (topic, partition, offset, timestamp) as audit columns
6. Add `silver_ingestion_timestamp` for lineage tracking

**Key learning:** The difference between `@dp.expect_or_drop` (silently drops bad rows) and `@dp.expect` (logs violations but keeps rows). This models real-world data quality gating.

#### Customers Silver — `customer_silver.py`

- Reads from `bronze.customers` (streaming because Lakeflow Connect uses streaming internally)
- Type-casts `account_open_date` string → `date`
- Adds `silver_ingestion_timestamp`

#### Fraud Watchlist Silver — `fraud_watchlist_silver.py`

- Normalizes string fields: `watchlist_id`, `entity_id`, `risk_level`, `action` → uppercase
- Parses `effective_from` string → timestamp using `dd-MMM-yyyy HH:mm:ss` format
- Tracks `bronze_ingestion_timestamp` and `silver_ingestion_timestamp`

---

### Phase 7 – Fraud Watchlist via Databricks Autoloader

**Goal:** Continuously pick up new fraud watchlist entries (as individual JSON files) from a Databricks Volume and land them in Bronze.

#### The watchlist data

`Fraud_watchlist_file_generation/fraud_watchlist.csv` contains entries like:

```
watchlist_id, watch_type, entity_id,         risk_level, action, reason_code
WL000001,     CARD,       5008514036965665,   HIGH,       BLOCK,  CARD_COMPROMISE
```

Each row is a suspected fraudulent card number (or merchant, or customer) flagged by the fraud team.

#### `Fraud_file_genrartion.py` (Databricks Notebook)

This notebook:
1. Reads `fraud_watchlist.csv`
2. Checks existing JSON files to find the latest `watchlist_id` (resume capability)
3. Writes **one JSON file per row** to `/Volumes/finguard_de_2/source/fraud_watchlist/source/`
4. Waits 5 seconds between files — simulating real-world batch uploads from a fraud analyst

```python
# Each row becomes a separate JSON file in the Volume
json_content = json.dumps(row_dict)
dbutils.fs.put(file_path, json_content, overwrite=True)
time.sleep(5)  # Simulate incremental updates from fraud analyst
```

#### Bronze ingestion via Autoloader — `fraud_watchlist_bronze.py`

```python
streaming_df = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.inferColumnTypes", "true")
    .load("/Volumes/finguard_de_2/source/fraud_watchlist/source/")
)
```

**Key learnings about Autoloader:**
- Automatically discovers **new files** — no need to track which files have been processed
- Maintains its own internal checkpoint
- `cloudFiles.inferColumnTypes` automatically casts to the right types
- `_metadata.file_path` provides the source file path for lineage

`03_Autoloader.py` was the exploratory notebook used to test Autoloader before adding it to the production pipeline.

---

### Phase 8 – Gold Layer (Fraud Alerts & Analytics)

**Goal:** Build real-time alert tables by joining streams with static and streaming data.

#### Alert 1: High-Value Transactions — `high_value_transactions_alert.py`

**Pattern: Stream-Static Join**

```python
transactions = spark.readStream.table("silver.transactions")    # streaming
customers    = spark.read.table("silver.customers")             # static (batch)

joined_df = (transactions
    .join(customers, transactions.customer_id == customers.customer_id, "left")
    .filter(F.col("amount") > F.col("transaction_limit"))       # amount exceeds limit
)
```

- Each transaction is joined with the customer's `transaction_limit`
- If `amount > transaction_limit`, an alert is generated with a unique `alert_id`
- Alert contains: customer email, full name, transaction details, merchant info

**Key learning:** Stream-static joins are the simplest pattern — the static table is loaded once and reused for each micro-batch.

#### Alert 2: Fraud Card Watchlist — `fraud_card_alert.py`

**Pattern: Stream-Stream Join with Watermarking**

This is the most complex join — two streaming tables joined together:

```python
transactions    = spark.readStream.table("silver.transactions")    # streaming
fraud_watchlist = spark.readStream.table("silver.fraud_watchlist") # streaming

transactions_wm  = transactions.withWatermark("transaction_timestamp", "5 minutes")
watchlist_wm     = fraud_watchlist.withWatermark("effective_from", "5 minutes")

fraud_detected = (transactions_wm
    .join(watchlist_wm,
          transactions_wm.card_number == watchlist_wm.entity_id,  # card number match!
          "inner")
    .join(customers, ...)  # enrich with customer name and email
)
```

**Why watermarks are needed for stream-stream joins:**

![Watermarks in Structured Streaming](Notes/refernce%20image/Screenshot%202026-08-28%20120121.png)

Watermarks tell Spark: _"If data is more than N minutes late, consider the window closed and clean up state."_ Without watermarks, Spark would hold state forever, causing **unbounded memory growth** — making the pipeline eventually crash.

**Key learning:** Stream-stream joins require watermarks on **both** streams. The watermark threshold controls the tradeoff between:
- **Correctness** (larger window = less late data dropped)
- **Memory / State** (smaller window = less state held in memory)

This alert generates entries like:

```
alert_id:              FRAUD-TXF234567-WL000001
alert_type:            FRAUD_WATCHLIST_MATCH
card_number:           5008514036965665        ← matched against watchlist
customer_name:         Rahul Sharma
customer_email:        databeli14@gmail.com
transaction_amount:    45231.89
watchlist_risk_level:  HIGH
action:                BLOCK
```

#### Databricks Pipeline Graph — Complete Gold Layer

![Complete Databricks Pipeline Graph](Notes/refernce%20image/Screenshot%202026-09-01%20120244.png)

This screenshot shows the full Lakeflow pipeline graph with all tables linked:
- `fraud_watchlist` (Bronze) → `fraud_watchlist` (Silver)
- `transactions` (Bronze) → `transactions` (Silver, with 5 data quality expectations)
- `customers` (Silver) — static
- All three → `fraud_card_alert`, `high_value_transactions_alert`, `transaciton_count_by_minute`, `transaciton_count_by_minute_sliding_window`

---

### Phase 9 – Streaming Windows & Watermarking

**Goal:** Learn tumbling and sliding window aggregations on the transaction stream.

![Tumbling vs Sliding Windows](Notes/refernce%20image/Screenshot%202026-09-01%20104440.png)

#### Tumbling Window — `transaciton_count_by_minute.py`

```python
transaction_count_df = transactions_wm.groupBy(
    F.window("transaction_timestamp", "1 minute")   # non-overlapping, fixed 1-min windows
).agg(F.count("*").alias("transaction_count"))
```

- Each transaction belongs to **exactly one** 1-minute window
- Results produced when the window closes (after watermark passes)
- Output: `window_start`, `window_end`, `transaction_count`

#### Sliding Window — `transaciton_count_by_minute_sliding_window.py`

```python
transaction_count_df = transactions_wm.groupBy(
    F.window("transaction_timestamp", "5 minutes", "1 minute")  # 5-min window, slides every 1 min
).agg(F.count("*").alias("transaction_count"))
```

- Each transaction belongs to **multiple** overlapping windows
- Results produced every 1 minute (slide interval)
- Higher computational cost but more up-to-date insights

**When to use each:**

| | Tumbling | Sliding |
|---|---|---|
| **Overlap** | None | Yes |
| **Events per window** | 1 | Multiple |
| **Computation** | Lower | Higher |
| **Use case** | Simple periodic aggregations | Continuous trend monitoring |

---

## 🎓 What I Learned

This project was a complete hands-on journey through modern data engineering. Here is a summary of every major concept practiced:

### Streaming Fundamentals
- ✅ **Batch vs Streaming** — trade-offs in latency, cost, and complexity
- ✅ **Kafka Producer/Consumer** — SASL/SSL auth, idempotent producers, topic partitions, offsets
- ✅ **Spark Structured Streaming** — `readStream`, `writeStream`, trigger modes, checkpointing
- ✅ **Watermarks** — handling late-arriving data, state management, memory bounds
- ✅ **Tumbling Windows** — fixed, non-overlapping time-based aggregations
- ✅ **Sliding Windows** — overlapping windows for continuous monitoring

### Medallion Architecture on Delta Lake
- ✅ **Bronze Layer** — Raw landing zone, no transformations, full audit trail
- ✅ **Silver Layer** — Schema enforcement, data quality checks (`@dp.expect_or_drop`), type casting
- ✅ **Gold Layer** — Business logic, alert generation, analytical aggregations
- ✅ **Delta Lake** — ACID transactions, schema evolution, time travel

### Streaming Joins
- ✅ **Stream-Static Join** — Transactions (stream) × Customers (static table)
- ✅ **Stream-Stream Join** — Transactions × Fraud Watchlist (both streaming, both need watermarks)
- ✅ **Stateful vs Stateless processing** — why stateful joins need watermarks

### Ingestion Patterns
- ✅ **Kafka ingestion** — via `spark.readStream.format("kafka")` with SASL_SSL
- ✅ **Databricks Autoloader** — file-based CDC with `cloudFiles`, schema inference, `_metadata` column
- ✅ **Lakeflow Connect** — managed PostgreSQL CDC into Delta Lake
- ✅ **Secret Scopes** — storing and retrieving Kafka credentials without hardcoding

### Data Engineering Best Practices
- ✅ **Data quality expectations** — drop vs. quarantine bad records
- ✅ **Declarative pipelines** — `@dp.table`, `@dp.expect_or_drop` decorators
- ✅ **Luhn algorithm** — for generating valid card numbers in the simulator
- ✅ **Python project structure** — `pyproject.toml`, `uv`, dataclasses, type hints, `__slots__`
- ✅ **Fraud signal engineering** — velocity checks, impossible travel, card testing detection

---

## ⚙️ How to Run Locally

### Prerequisites

- Python 3.12+
- [`uv`](https://docs.astral.sh/uv/) package manager (or pip)
- A [Confluent Cloud](https://confluent.io) account with a Kafka cluster and topic
- A Databricks workspace (Free Edition works)
- A [Neon](https://neon.tech) PostgreSQL database (optional, only needed for customer data phase)

### 1. Clone the repository

```bash
git clone https://github.com/AshwinBalaji14/FinGuard-DE.git
cd FinGuard-DE
```

### 2. Set up the Python environment

```bash
# Install uv if not already installed
pip install uv

# Create virtual environment and install dependencies
uv sync
```

Or with pip:

```bash
cd kafka_producer
python -m venv .venv

# Windows
.\.venv\Scripts\Activate.ps1

# macOS/Linux
source .venv/bin/activate

pip install -r requirements.txt
```

### 3. Configure environment variables

Create `kafka_producer/.env`:

```env
BOOTSTRAP_SERVERS=<your-confluent-bootstrap-server>:9092
API_KEY=<your-api-key>
API_SECRET=<your-api-secret>
TOPIC_NAME=Credit_card_Transactaion
TRANSACTIONS_PER_SECOND=5
FRAUD_PERCENTAGE=0.08
TOTAL_CUSTOMERS=1000
TOTAL_MERCHANTS=200
RANDOM_SEED=42
```

### 4. Run the producers

```bash
cd kafka_producer

# Stream normal transactions (continuous loop)
python producer_normal.py

# Simulate high-value fraud (in a separate terminal — runs once)
python producer_fraud_transaction.py

# Simulate watchlisted card fraud (in a separate terminal — runs once)
python producer_fraud_card.py
```

### 5. Verify with the consumer

```bash
python consumer.py
```

### 6. Databricks pipeline setup

1. Upload the `Fin_guard/Fin_guard/` folder to your Databricks workspace
2. Run `02_Setup_Secret_Scope.py` to configure secrets with your Kafka credentials
3. Run `01_kafka_streaming_test.py` to verify Kafka connectivity
4. Create a Lakeflow Pipeline and add all files from `transformations/`
5. Run the pipeline and watch data flow Bronze → Silver → Gold in real time

---

## 📸 Project Screenshots Gallery

| What it shows | Screenshot |
|---|---|
| **Streaming vs Batch overview** | ![](Notes/refernce%20image/Screenshot%202026-08-28%20115232.png) |
| **FinGuard use case — background and problem** | ![](Notes/refernce%20image/Screenshot%202026-08-28%20120034.png) |
| **Watermarks in Structured Streaming** | ![](Notes/refernce%20image/Screenshot%202026-08-28%20120121.png) |
| **Databricks Lakeflow Pipeline running** | ![](Notes/refernce%20image/Screenshot%202026-08-31%20121442.png) |
| **Lakeflow Connect — customer ingestion** | ![](Notes/refernce%20image/Screenshot%202026-08-31%20135119.png) |
| **FinGuard full architecture diagram** | ![](Notes/refernce%20image/Screenshot%202026-09-01%20100656.png) |
| **Tumbling vs Sliding windows** | ![](Notes/refernce%20image/Screenshot%202026-09-01%20104440.png) |
| **Complete pipeline graph in Databricks** | ![](Notes/refernce%20image/Screenshot%202026-09-01%20120046.png) |
| **Gold layer — all alert tables** | ![](Notes/refernce%20image/Screenshot%202026-09-01%20120244.png) |
| **Confluent Cloud — live Kafka messages** | ![](Notes/refernce%20image/Screenshot%202026-09-01%20120400.png) |

---

## 🤝 About This Project

This project was built entirely as a **self-directed learning exercise** to deeply understand modern data engineering patterns. Every component was built from scratch, tested, debugged, and documented in real time (see `Notes/path.txt` for the raw learning log).

**Author:** Ashwin Balaji  
**GitHub:** [AshwinBalaji14](https://github.com/AshwinBalaji14)  
**Project Type:** Learning / Portfolio  
**Duration:** ~1 week (Aug 28 – Sep 1, 2026)

---

<div align="center">
  <p>If this project helped you learn something new, consider giving it a ⭐!</p>
</div>
