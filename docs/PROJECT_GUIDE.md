# Project guide

This page is the practical map of the repository. It explains what runs, where the data goes, and which file owns each part of the system.

## The flow in plain English

1. The source simulator creates synthetic customers, accounts, and transactions.
2. An event publisher writes transactions to Kafka. The landing bridge writes a replayable NDJSON copy to `data/landing/`.
3. Databricks reads new landing files with Auto Loader. Its checkpoint remembers which files have already been seen.
4. Bronze keeps the raw event. Silver normalizes the useful transaction fields and adds `customer_name`.
5. Fraud detection evaluates amount, device, beneficiary, location, and balance signals. New rules are merged into the alert history; existing alerts are not duplicated.
6. Gold creates reporting marts for transactions, daily totals, and customer risk.
7. The dashboard task refreshes the published dashboard only after Gold and fraud detection succeed, then emails the dashboard snapshot to the configured subscriber.

## Repository map

| Path | Responsibility |
|---|---|
| `source_simulator/database.py` | SQLite connection, schema initialization, and transactions |
| `database/schema.sql` | Operational source tables |
| `source_simulator/customer_names.py` | Repeatable synthetic Indian names from a customer ID |
| `source_simulator/generate_historical.py` | Batch creation of customers, accounts, and history |
| `source_simulator/continuous.py` | New live transactions and controlled fraud-demo events |
| `source_simulator/events.py` | Stable event envelope and timestamps |
| `producers/outbox_publisher.py` | Reliable outbox-to-Kafka publishing |
| `ingestion_bridge/landing_bridge.py` | Kafka-to-NDJSON landing with offset and event deduplication |
| `fraud/rules.py` | Explainable fraud rules and severity levels |
| `fraud/detect.py` | Local alert persistence and notification queueing |
| `monitoring/reconciliation.py` | Source/landing/alert consistency checks |
| `databricks/notebooks/00_generate_demo_events.py` | Daily Databricks-side event generator; creates 700 events and five fraud test events |
| `databricks/notebooks/01_bronze.py` | Incremental Auto Loader ingestion and idempotent Bronze merge |
| `databricks/notebooks/02_silver.py` | Flattening, typing, and Silver customer name propagation |
| `databricks/notebooks/03_gold.py` | Transaction and customer-risk reporting marts |
| `databricks/notebooks/04_fraud_detect.py` | Incremental Delta alert merge keyed by event and rule |
| `databricks/notebooks/05_email_report.py` | Optional secret-backed custom SMTP report |
| `databricks/sql/00_create_schema.sql` | Databricks schemas and table setup |
| `databricks/sql/reconciliation.sql` | SQL checks for counts, duplicates, and alert integrity |
| `scripts/refresh_customer_names.py` | Updates existing local customers to deterministic Indian demo names |
| `powerbi/export_local.py` | Local Gold export for Power BI or other BI tools |
| `tests/` | Unit and integration coverage for the local path |

## Incremental behavior

There are three separate protections:

- Auto Loader checkpointing reads only new files after the first run.
- Bronze merges by `source_file + raw_payload`, so retries do not create duplicate raw events.
- Fraud alerts merge by `event_id + detection_rule`, so the same event can be reprocessed safely without duplicating its alert rules.

Gold reporting tables are rebuilt from the current Silver data for a clean analytical view. The fraud alert table is intentionally append-preserving.

## Customer names

Names are synthetic and deterministic. The same customer ID always maps to the same Indian-style name, which makes reruns stable and avoids fake-looking values such as `CU`. Existing SQLite rows can be refreshed with:

```powershell
.\.venv\Scripts\python.exe scripts\refresh_customer_names.py
```

The name is included in local payloads and Databricks Silver/Gold output. It is safe to use in screenshots because it is generated demo data.

## Email behavior

The active Databricks job is configured for one daily run at 10:00 AM IST. `dashboard_refresh` runs last and sends the published dashboard snapshot to `rajhansraj2000@gmail.com` only after upstream tasks succeed. The optional SMTP notebook is kept separate so a missing SMTP secret cannot break the main pipeline.

## Useful checks

```powershell
.\.venv\Scripts\python.exe -m pytest -q
git status --short
```

For Databricks, check the six task statuses in order and confirm that the latest `dashboard_refresh` run completed after `fraud_detect` and `gold_marts`.
