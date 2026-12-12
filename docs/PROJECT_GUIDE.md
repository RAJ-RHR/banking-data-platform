# Beginner project guide

This is a Databricks-only demo. It has no local Kafka broker, Windows service, SQLite runtime, or laptop process.

## Processing flow

1. `00_generate_demo_events.py` creates 700 synthetic events and five controlled fraud examples per daily run.
2. `01_bronze.py` uses Auto Loader and a durable checkpoint. Its Delta merge prevents duplicate files and payloads.
3. `02_silver.py` parses the event envelope, types the transaction columns, and appends only new event IDs.
4. `03_gold.py` creates transaction and customer-risk marts.
5. `04_fraud_detect.py` scores transactions, incrementally merges alerts, migrates old raw IDs, and creates dashboard-ready tables.
6. The final dashboard task refreshes the published dashboard and its email subscription.

## Important tables

| Table | Purpose |
|---|---|
| `banking_bronze.bronze_events` | Raw event history |
| `banking_silver.fact_transactions` | Clean incremental transactions |
| `banking_gold.fact_transactions` | Reporting transaction mart |
| `banking_gold.customer_risk_summary` | Customer-level aggregation |
| `banking_gold.fact_fraud_alerts` | Append-preserving fraud history |
| `banking_gold.fraud_dashboard_recent` | Fraud visuals and latest-run risk table |
| `banking_gold.dashboard_activity` | Consolidated transaction/fraud dataset |

## Customer IDs

Bronze/Silver retain raw IDs for stable keys. Gold, fraud, and dashboard output use `Indian_Name_CUST_*`, for example `Aditi_Sharma_CUST_0000001`.

## Schedule and verification

The job runs daily at 10:00 AM IST. A successful run must finish `generate_events`, `bronze_ingest`, `silver_transform`, `fraud_detect`, `gold_marts`, and `dashboard_refresh`. The dashboard email subscription is sent only after the final task succeeds.

## Copying the project

Copy the repository into a new GitHub repository, upload the `databricks/notebooks` folder, run the schema SQL, create the six tasks in the documented order, set the Volume path, and publish the dashboard from the two dashboard-ready Gold tables. No local dependency installation is needed.
