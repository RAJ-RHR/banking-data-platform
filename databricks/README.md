# Databricks deployment

This folder contains the complete Databricks implementation. It has no token, password, local Kafka dependency, or laptop-only path.

## Job and schedule

The verified job is `banking_hourly_pipeline`. The name is retained for compatibility, but the trigger is **daily at 10:00 AM Asia/Kolkata (IST)** on serverless compute.

```text
generate_events -> bronze_ingest -> silver_transform
                              -> fraud_detect
                              -> gold_marts
                              -> dashboard_refresh
```

`dashboard_refresh` runs after fraud and Gold tasks succeed. The generator creates 700 synthetic events per run, including five controlled high-value fraud events.

## Notebook order

1. `00_generate_demo_events.py` writes new NDJSON event files to the landing Volume.
2. `01_bronze.py` uses Auto Loader with a durable checkpoint and an idempotent Delta merge.
3. `02_silver.py` parses and appends only unseen `event_id` values.
4. `03_gold.py` refreshes transaction and customer-risk marts.
5. `04_fraud_detect.py` incrementally merges fraud alerts and migrates old raw IDs to the readable format.
6. `05_email_report.py` is an optional SMTP implementation; the primary email path is the Databricks dashboard subscription.

## Customer ID contract

Bronze and Silver retain the raw technical ID for stable deduplication. Gold, fraud, and dashboard-facing outputs use:

`<Indian_Name>_<raw_customer_id>`

For example: `Aditi_Sharma_CUST_0000001`.

## Dashboard tables

`04_fraud_detect.py` maintains:

- `banking_gold.fraud_dashboard_recent`: fraud alerts with severity, risk score, latest-pipeline marker, and 7/15/30-day flags.
- `banking_gold.dashboard_activity`: every transaction enriched with fraud status, severity, and the same date-window flags.

Use these two tables for a consolidated dashboard. Add a shared 7-day, 15-day, and 30-day control and apply it to every visual. The top risk table should sort by `risk_score DESC, event_time DESC` and filter `is_latest_pipeline = true`.

## Deployment

1. Run `sql/00_create_schema.sql`.
2. Upload the notebooks and create the six tasks using the order above.
3. Set the landing Volume path and checkpoint path in the notebook widgets.
4. Run the job manually and verify all tasks.
5. Publish the dashboard and subscribe `rajhansraj2000@gmail.com` to the daily snapshot.
