# Real-Time Banking Data Platform & Fraud Detection

This repository builds a synthetic banking source system, a local Kafka/KRaft event path, a file-based landing bridge for Databricks Free Edition, and a rules-based fraud analytics layer.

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

## Installation and delivery plan

1. Install the Python dependencies into a project-local virtual environment.
2. Download a portable Java 17 runtime and Apache Kafka distribution into `.tools` so administrator privileges are not required.
3. Create the SQLite operational schema and batch-oriented historical generator.
4. Add the continuously running simulator, Kafka producers, topics, retry/DLQ handling, and file landing bridge.
5. Add Databricks notebooks and SQL for Bronze, Silver, Gold, reconciliation, and fraud alerts.
6. Add SMTP-safe alert queuing and a Power BI-ready export layer.
7. Run unit, integration, and end-to-end smoke tests. Account sign-in, SMTP credentials, and Power BI/Databricks UI actions will remain user-controlled.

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

The Databricks demo path is configured as an hourly serverless job in the
Asia/Kolkata timezone:

`generate_events -> bronze_ingest -> silver_transform -> {fraud_detect, gold_marts} -> dashboard_refresh`

Each scheduled run generates 700 synthetic events in the Databricks Volume
landing path, then processes them through Bronze, Silver, and Gold. The
generator also adds five controlled fraud events per run so the fraud path can
be validated continuously. `fraud_detect` scores the Silver records and uses
an incremental Delta `MERGE` into `banking_gold.fact_fraud_alerts`, keyed by
`event_id + detection_rule`; it never overwrites prior alerts. `gold_marts`
refreshes the reporting tables without touching alert history, and the final
`dashboard_refresh` task refreshes the published Banking Operations dashboard
after both downstream tasks succeed. The Bronze notebook uses Auto Loader with a durable checkpoint and `availableNow`
trigger, so only newly discovered files are read after the checkpoint is
established. Its `foreachBatch` Delta merge uses `source_file + raw_payload`
as an idempotency key, preventing duplicate inserts during retries or reruns.

Live paths:

- Landing: `/Volumes/workspace/default/banking_landing/topic=bank-transactions`
- Checkpoint root: `/Volumes/workspace/default/banking_landing/_checkpoints`
- Bronze table: `banking_bronze.bronze_events`

This scheduled Databricks demo path generates its own files automatically. The
local Kafka simulator and landing bridge remain available when the source
system is intended to run on the Windows machine.

