# Real-Time Banking Data Platform & Fraud Detection

This is a small, end-to-end banking data platform built for learning and demos. It generates synthetic Indian banking activity, moves events through Kafka or a Databricks landing volume, applies fraud rules, and exposes reporting tables for a dashboard. No real customer or banking data is used.

The project has two supported paths:

- Local path: SQLite -> Kafka/KRaft -> landing files -> local fraud detection and reconciliation.
- Databricks path: scheduled event generation -> Auto Loader Bronze -> Silver -> Gold/fraud -> dashboard refresh and email subscription.

The Databricks path is the one currently configured in the workspace.

## Phase 1 environment assessment

Assessment completed on 2026-12-12:

| Component | Result |
|---|---|
| OS | Windows 11 64-bit, build 26320 |
| Memory | 7.84 GB RAM |
| Free disk | Approximately 103 GB on C: |
| Python | 3.12.6 at `C:\Python312\python.exe` |
| Git | 2.34.1 |
| VS Code | 1.150.0 |
| PowerShell | 7.6.9 |
| Java | Not usable; `javapath` points to a missing executable |
| Kafka | Not installed/detected |
| Docker | Not installed; only an empty `C:\Program Files\Docker` folder was detected |
| Power BI Desktop | Not detected |
| Databricks | Requires user sign-in and workspace inspection |

The repository was initially empty apart from Git metadata. Ports 9092, 9093, 8080, 443, and 5000 were free during the audit.

## Installation and local run

1. Create the project virtual environment and install `requirements.txt`.
2. Copy `.env.example` to `.env` if you are running the local simulator.
3. Initialize SQLite and generate historical data with the commands in `docs/RUNBOOK.md`.
4. Start Kafka, the publisher, and the landing bridge only when you want to exercise the local path.
5. Run the tests with `..venv\Scripts\python.exe -m pytest -q`.

The Databricks notebooks are uploaded separately because workspace paths, volumes, and credentials belong to the Databricks account, not to Git.

## Safety and cost boundaries

- All generated data is synthetic.
- No local Kafka listener is exposed beyond localhost.
- Secrets are read from environment variables and never committed.
- No paid cloud resources are created by this repository.
- Historical generation is batch-oriented and uses SQLite transactions to respect the 8 GB RAM limit.

See `docs/SETUP.md` for the executable setup path and `docs/ARCHITECTURE.md` for the local-to-cloud design.

## Verified local path

The implemented local path has been smoke-tested with a small synthetic dataset: SQLite source state -> Kafka 4.4.0 KRaft -> 8 landed NDJSON events -> 11 idempotent fraud alerts -> reconciliation `PASS`. Run the full suite with `.\.venv\Scripts\python.exe -m pytest -q`.

The default historical load has also been executed successfully: 50,000 customers, 65,000 accounts, 500,000 transactions, 30,000 cards, 10,000 loans, 80,000 beneficiaries, 100 branches, and 50,000 KYC records. SQLite foreign-key checks returned zero violations and zero negative balances; the database is approximately 172 MB.

## Automated Databricks pipeline

The configured job is named `banking_hourly_pipeline` for backward compatibility, but it is scheduled once per day at **10:00 AM Asia/Kolkata (IST)**. It is not an hourly trigger.

The task flow is:

`generate_events -> bronze_ingest -> silver_transform -> {fraud_detect, gold_marts} -> dashboard_refresh`

Each daily run generates 700 synthetic events, including five deliberate high-value fraud test events. Customer names are deterministic synthetic Indian names such as `Aditi Sharma` and `Rahul Mehta`; they are not scraped or copied from real people. Existing SQLite customer rows can be refreshed with `scripts/refresh_customer_names.py`.

The Bronze notebook uses Auto Loader with a durable checkpoint and `availableNow`, so only newly discovered files are read. Its `foreachBatch` Delta merge uses `source_file + raw_payload` as an idempotency key. Silver carries `customer_name` forward, Gold exposes it in the transaction and customer-risk marts, and the fraud task incrementally merges alerts using `event_id + detection_rule`. Old alerts are preserved.

The final dashboard task runs only after fraud detection and Gold marts succeed. It refreshes the published Banking Operations dashboard and is configured to send the dashboard snapshot to `rajhansraj2000@gmail.com` once per successful daily run at 10:00 AM IST.

Live paths:

- Landing: `/Volumes/workspace/default/banking_landing/topic=bank-transactions`
- Checkpoint root: `/Volumes/workspace/default/banking_landing/_checkpoints`
- Bronze table: `banking_bronze.bronze_events`

## Where generated data is stored

- Databricks raw files: `/Volumes/workspace/default/banking_landing/topic=bank-transactions`
- Databricks Bronze: `banking_bronze.bronze_events`
- Databricks Silver: `banking_silver.silver_transactions`
- Databricks transactions mart: `banking_gold.fact_transactions`
- Databricks customer-risk mart: `banking_gold.customer_risk_summary`
- Databricks fraud history: `banking_gold.fact_fraud_alerts`
- Local operational database: `data/banking.sqlite3`
- Local landing files: `data/landing/`

The complete beginner-friendly code map is in `docs/PROJECT_GUIDE.md`.

This scheduled Databricks demo path generates its own files automatically. The
local Kafka simulator and landing bridge remain available when the source
system is intended to run on the Windows machine.
