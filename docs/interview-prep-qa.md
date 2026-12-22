# FinGuard — Interview Preparation Q&A

## Architecture & Design

### Q1: Walk me through the FinGuard architecture at a high level.

FinGuard is a real-time credit card fraud detection pipeline built on Databricks with a Medallion Architecture. The system has three ingestion paths: (1) Kafka Structured Streaming for live credit card transactions, (2) Databricks Autoloader for fraud watchlist files arriving as JSON, and (3) Lakeflow Connect CDC for customer master data from PostgreSQL. All three land in Bronze as raw data, get cleaned and validated in Silver, and produce four Gold-layer outputs — two fraud alert tables (stream-static and stream-stream joins) and two window aggregation tables (tumbling and sliding). Everything runs on Delta Lake under Unity Catalog governance with Databricks Secret Scopes for credential management.

### Q2: Why did you choose a streaming architecture instead of batch for fraud detection?

Fraud detection has a hard latency requirement — fraudulent transactions need to be identified in seconds, not minutes or hours. If a stolen card is being used, every second of delay means another potentially fraudulent transaction goes through. Batch processing, even with short intervals (say 5 minutes), would allow dozens of fraudulent transactions to complete before detection. Streaming with Spark Structured Streaming processes each micro-batch as it arrives from Kafka, keeping the detection window to seconds. The tradeoff is increased complexity — especially around state management for stream-stream joins — but for fraud detection, the latency benefit justifies it.

### Q3: Why three different ingestion patterns? Couldn't you use Kafka for everything?

Each data source has fundamentally different characteristics:

- **Transactions** — High-volume, continuous, real-time. Kafka is the natural fit: the Python producer publishes at 5+ TPS, and Spark Structured Streaming consumes it with sub-second latency.
- **Fraud watchlist** — File-based, irregular arrivals. Fraud analysts drop JSON files into a volume when they flag new cards. Autoloader is purpose-built for this: it automatically discovers new files, maintains its own checkpoint, and handles schema inference.
- **Customer master data** — Relational, low-change-rate reference data stored in PostgreSQL. Lakeflow Connect handles incremental CDC using `update_timestamp` without custom code.

Using Kafka for all three would mean building unnecessary producers and consumers for data that doesn't need real-time streaming. Autoloader and Lakeflow Connect are managed services that eliminate operational overhead.

### Q4: Why Confluent Cloud Kafka instead of self-hosted or Amazon MSK?

Confluent Cloud was chosen for managed operations — no broker maintenance, automatic scaling, built-in monitoring, and native SASL_SSL authentication. For this pipeline's volume (thousands of TPS), a single-cluster Confluent deployment handles it without operational overhead. If this were at a scale requiring multi-region replication or exactly-once semantics across services, the choice might differ, but for a fraud detection pipeline where the critical path is Kafka → Databricks, Confluent's managed offering removes the operational burden of Kafka cluster management.

---

## Kafka & Producers

### Q5: How does the Kafka producer guarantee message delivery?

The producer uses three key configurations:
- `acks: all` — the broker waits for all in-sync replicas to acknowledge before confirming delivery
- `enable.idempotence: True` — prevents duplicate messages if the producer retries (Kafka deduplicates by producer ID + sequence number)
- `retries: 5` with `retry.backoff.ms: 500` — automatic retry on transient failures

Together, these provide at-least-once delivery with idempotence effectively giving exactly-once semantics at the producer level. On the consumer side (Databricks), Spark Structured Streaming uses checkpointing to track offsets, so the end-to-end guarantee is effectively exactly-once.

### Q6: How does the fraud scoring engine work?

The `FraudEngine` evaluates each transaction against 8 signal types, each with a weighted score. For example, `IMPOSSIBLE_TRAVEL` (+50) checks if the customer's previous transaction was in Delhi and the current one is in London within 20 minutes. `VELOCITY_FRAUD` (+45) uses a sliding window over the customer's transaction history to detect 5+ transactions in 30 seconds. The scores are summed and capped at 100.

The critical design decision: **fraud scores are stripped before publishing to Kafka**. The `producer_normal.py` removes `fraud_score` and `fraud_reason` from the payload. This mimics real-world architecture — the transaction source (POS terminal, mobile app) doesn't know if it's fraud. Detection happens downstream in the pipeline through streaming joins and rules.

### Q7: Why do you have three separate producers instead of one?

Each producer serves a different testing purpose:
- `producer_normal.py` — Continuous baseline flow with realistic amounts. Used to verify end-to-end streaming.
- `producer_fraud_transaction.py` — Forces amount > 100K to trigger the `high_value_transactions_alert` (stream-static join). Runs once to inject a test event.
- `producer_fraud_card.py` — Uses a specific card number (`5008514036965665`) that's on the fraud watchlist. Triggers the `fraud_card_alert` (stream-stream join).

This separation makes it easy to test each Gold-layer alert independently without polluting the normal transaction stream.

---

## Medallion Architecture

### Q8: What happens in each layer of the Medallion Architecture?

**Bronze** — Raw landing zone. No transformations. Kafka messages land with their raw JSON `value` string plus metadata (topic, partition, offset, timestamp, ingestion_timestamp). The goal is immutability and full audit trail.

**Silver** — Cleaned and validated. For transactions: `from_json()` parses the raw JSON string using a strict `StructType` schema, `@dp.expect_or_drop` enforces NOT NULL on critical fields (transaction_id, customer_id, card_number, merchant_id), and `@dp.expect` logs amount > 0 violations without dropping. Kafka metadata (topic, partition, offset) is preserved as audit columns. Silver adds `silver_ingestion_timestamp` for lineage.

**Gold** — Business logic and analytics. Four tables: (1) `high_value_transactions_alert` joins transactions with customers to flag amounts exceeding `transaction_limit`, (2) `fraud_card_alert` joins two streams to match card numbers against the fraud watchlist, (3-4) tumbling and sliding window aggregations for transaction volume monitoring.

### Q9: How do you handle schema changes in the Bronze layer?

For Kafka transactions, the Bronze layer stores the raw `value` as a string — the schema is not enforced at Bronze. If the upstream producer adds a new field, it lands in Bronze without issues. Schema enforcement happens at Silver where `from_json()` with a defined `StructType` extracts known fields. Unknown fields are silently ignored rather than causing failures. For the Autoloader path, `cloudFiles.inferColumnTypes` handles schema inference, and new columns in watchlist JSON files are automatically picked up. Delta Lake's schema evolution (`mergeSchema`) can be enabled if needed.

### Q10: What's the difference between `@dp.expect_or_drop` and `@dp.expect`?

`@dp.expect_or_drop("valid_transaction_id", "transaction_id IS NOT NULL")` **silently drops** rows that fail the expectation. The row never reaches the output table, and a metric is logged in the pipeline run statistics.

`@dp.expect("valid_amount", "amount > 0")` **logs the violation** but keeps the row. The transaction with amount <= 0 still flows through to Gold — this is intentional because a zero-amount transaction might be a legitimate void or refund, and we'd rather alert on it downstream than lose it.

The pattern here is: drop rows missing critical identifiers (can't process without them), but keep rows with suspicious values (flag them, don't lose them).

---

## Streaming Joins

### Q11: Explain the stream-stream join in `fraud_card_alert`. Why is it harder than a stream-static join?

The `fraud_card_alert` joins **two streaming tables**: `silver.transactions` and `silver.fraud_watchlist`. Both are continuously updated.

A stream-static join is simple: Spark loads the static table once per micro-batch and joins against it. No state management needed.

A stream-stream join requires **state management**: Spark must buffer rows from both streams to handle the case where a transaction arrives before its matching watchlist entry (or vice versa). Without bounds on this state, it would grow unboundedly and eventually crash.

**Watermarks solve this.** We set `withWatermark("transaction_timestamp", "5 minutes")` on transactions and `withWatermark("effective_from", "5 minutes")` on the watchlist. This tells Spark: "data arriving more than 5 minutes late should be considered dropped, and state older than the watermark can be cleaned up."

The tradeoff: a 5-minute watermark means we might miss a match if a transaction or watchlist entry arrives more than 5 minutes late. A larger watermark catches more late data but holds more state in memory. For fraud detection, 5 minutes is reasonable — if a fraudulent card entry doesn't match within 5 minutes of the transaction, the operational response would already be too late.

### Q12: What would happen if you removed the watermarks from the stream-stream join?

Without watermarks, Spark would need to keep **all historical state** from both streams indefinitely. Every transaction ever seen would stay in memory in case a future watchlist entry matches it, and vice versa. This would cause:

1. **Unbounded memory growth** — the state store grows linearly with time
2. **Increasing checkpoint sizes** — recovery time after failure grows
3. **Eventually, OOM crash** — the driver or executor runs out of memory

The pipeline would work for a few hours or days, then fail under state pressure. This is the classic pitfall of stream-stream joins without watermarks.

### Q13: Why is the high-value alert a LEFT JOIN while the fraud card alert is an INNER JOIN?

**`high_value_transactions_alert` uses LEFT JOIN**: Every transaction should be evaluated against the customer's `transaction_limit`, even if the customer record isn't found (maybe the customer was just created and hasn't been CDC'd yet). A LEFT JOIN ensures no transaction is silently dropped — worst case, `transaction_limit` is NULL and the filter `amount > transaction_limit` doesn't match, which is safe.

**`fraud_card_alert` uses INNER JOIN**: We only want to alert when a transaction's card number **matches** an entry in the fraud watchlist. An INNER JOIN returns only matched pairs. If a card isn't on the watchlist, there's nothing to alert on — unlike the high-value case, there's no meaningful output without a match.

---

## Infrastructure & Governance

### Q14: How are Kafka credentials managed?

Kafka credentials (bootstrap servers, API key, API secret) are stored in a **Databricks Secret Scope** named `finguard-scope` under the key `kafka_connection_details` as a JSON string. At runtime, `dbutils.secrets.get()` retrieves the secret, and `json.loads()` parses it. The credentials never appear in notebook output — Databricks redacts secret values in display/print.

The setup notebook (`02_Setup_Secret_Scope.py`) creates the scope via the Databricks REST API and stores the credentials. After initial setup, the credentials are managed entirely through the secret scope.

For the Python producers (which run outside Databricks), credentials are loaded from a `.env` file using `python-dotenv`. The `.env` file is gitignored and never committed.

### Q15: What role does Unity Catalog play in this pipeline?

Unity Catalog provides centralized governance:
- **Catalog structure**: `finguard_de_2` catalog with `bronze`, `silver`, `gold`, and `source` schemas
- **Access control**: Table-level permissions, audit logging
- **Data lineage**: Tracks data flow across pipeline stages
- **Volume management**: `/Volumes/finguard_de_2/source/` stores fraud watchlist JSON files and Autoloader checkpoints

Without Unity Catalog, each table would be an isolated Delta table with no centralized metadata. Unity Catalog makes it possible to query lineage (`WHERE did this gold table row come from?`), enforce access policies, and maintain a data catalog for discovery.

### Q16: Why PostgreSQL on Neon Cloud specifically?

Neon provides serverless PostgreSQL with automatic scaling and branching. For this pipeline, the key advantage is CDC support via Lakeflow Connect — Neon exposes a standard PostgreSQL wire protocol, and Lakeflow Connect uses `update_timestamp` column tracking for incremental CDC. The serverless model means zero operational overhead for a reference data store that gets written to infrequently (1000 initial customers + occasional updates).

---

## Data Quality & Testing

### Q17: How did you test the CDC pipeline?

The `customers_incremental.sql` script tests three CDC scenarios:
1. **INSERT** — 2 new customers (CUST001001, CUST001002) with fresh `update_timestamp`
2. **UPDATE** — CUST000001's `annual_income`, `risk_score`, `city`, and `state` are modified with a new `update_timestamp`
3. **Verification** — After running the Lakeflow Connect ingestion pipeline, the new and updated records should appear in `bronze.customers` → `silver.customers`

The CDC is timestamp-based: Lakeflow Connect tracks the max `update_timestamp` seen, and on the next run only fetches rows where `update_timestamp > last_seen`. This was verified by running the incremental SQL, triggering the pipeline, and confirming the changes propagated.

### Q18: How do you ensure data quality across the pipeline?

Three mechanisms:

1. **Declarative expectations** at Silver — `@dp.expect_or_drop` for hard constraints (missing IDs), `@dp.expect` for soft constraints (suspicious amounts). Databricks tracks pass/fail rates per expectation.

2. **Schema enforcement** — `from_json()` with a strict `StructType` at Silver means only known fields with correct types reach Silver. Malformed JSON or unexpected types result in NULL values, which get caught by the NOT NULL expectations.

3. **Watermark-based completeness** — For streaming joins, the 5-minute watermark defines the completeness boundary. Data within the watermark is guaranteed to be processed; data beyond it is explicitly dropped. This is a declared tradeoff, not silent data loss.

---

## Scaling & Production Considerations

### Q19: How would you scale this pipeline for 100x the transaction volume?

Three dimensions:

1. **Kafka** — Increase topic partitions. Each Spark executor reads from a partition, so more partitions = more parallelism. Confluent Cloud handles broker scaling transparently.

2. **Databricks** — Scale the Lakeflow Pipeline cluster (more workers, larger instances). Structured Streaming scales linearly with Kafka partitions. For the stream-stream join, consider sharding state by card number prefix to distribute the join state across executors.

3. **Delta Lake** — Partition Gold tables by date if query patterns are time-bounded. Enable Z-ordering on frequently filtered columns (e.g., `card_number`, `customer_id`). Auto-optimize and auto-compaction handle small file problems at scale.

### Q20: What happens if the pipeline goes down for 2 hours and comes back up?

Spark Structured Streaming uses **checkpointing**. Each micro-batch's processed Kafka offsets are durably stored. When the pipeline restarts:

1. It reads the checkpoint to find the last committed offset per partition
2. It resumes from that offset — no data is skipped, no duplicates
3. The 2-hour backlog is processed as a series of micro-batches (larger initial batch, then back to normal)

For the stream-stream join, the watermark state is also checkpointed. Transactions within the watermark window are still buffered. Transactions older than the watermark (> 5 minutes before the latest event timestamp) are dropped — which for a 2-hour outage means the first 1h55m of backlog would not match against watchlist entries from the same period. This is an acceptable tradeoff for fraud detection: if the pipeline was down for 2 hours, those transactions weren't being monitored in real-time anyway.

### Q21: What monitoring would you add in production?

1. **Kafka lag monitoring** — Consumer group lag to detect if Databricks is falling behind the producer rate
2. **Pipeline metrics** — Rows processed per batch, data quality expectation pass rates, batch processing latency
3. **Alert-level monitoring** — Track fraud_card_alert and high_value_transactions_alert output rates; a sudden spike indicates an attack, a sudden drop indicates a pipeline issue
4. **Checkpoint health** — Monitor checkpoint directory size and write latency
5. **State store metrics** — For stream-stream joins, monitor state store size to catch unbounded growth before it causes OOM

### Q22: What are the known limitations of this pipeline?

1. **No dashboard layer** — Gold tables exist but aren't connected to a visualization tool (Grafana, Power BI, Databricks SQL dashboards)
2. **Single-topic architecture** — All transaction types go through one Kafka topic. At scale, separating high-risk vs. normal transactions into separate topics could reduce processing overhead
3. **Static customer table in stream-static join** — The customer table is loaded once per micro-batch. If customer data changes during the batch, the join uses stale data until the next batch. For more critical use cases, switching to a stream-stream join would solve this
4. **Watermark tuning** — The 5-minute watermark is a fixed choice. A production system would tune this based on observed data arrival patterns, potentially different watermarks for different data sources
