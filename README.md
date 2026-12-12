# Databricks Banking Data Platform

![Databricks banking pipeline architecture](./databricks-banking-architecture.png)

**Personal project**

I built a Databricks-only pipeline that turns synthetic banking transactions into reporting tables and rule-based fraud alerts.

Each daily run generates 700 synthetic events, including five controlled fraud scenarios. Databricks Auto Loader ingests new files into Bronze, Silver appends unseen event IDs, and a Delta MERGE preserves fraud-alert history without duplicating existing alerts. Gold tables support transaction analysis and a dashboard with 7-, 15-, and 30-day reporting windows.

One design choice I wanted to demonstrate: rerunning a pipeline shouldn’t duplicate transactions or overwrite past alerts.

**Stack:** Databricks, PySpark, Delta Lake, Auto Loader, Databricks SQL  
**GitHub:** https://github.com/RAJ-RHR/banking-data-platform

This repository is a Databricks-only synthetic banking analytics project. It generates demo banking events inside Databricks, loads them incrementally through Bronze and Silver Delta tables, builds Gold reporting marts, detects fraud, and refreshes a consolidated dashboard. No real customer data or credentials are included.

## Architecture

```text
Databricks event generator
        |
        v
Landing Volume (NDJSON)
        |
        v
Bronze Auto Loader + idempotent Delta merge
        |
        v
Silver incremental transaction table
        |
        +--> Gold transaction and customer-risk marts
        +--> Incremental fraud alerts
        +--> Dashboard activity and recent-risk marts
        |
        v
Published dashboard + scheduled email snapshot
```

The configured job is named `banking_hourly_pipeline` for compatibility, but it runs once daily at **10:00 AM IST**. Its task flow is:

`generate_events -> bronze_ingest -> silver_transform -> {fraud_detect, gold_marts} -> dashboard_refresh`

## Data locations

- Landing files: `/Volumes/workspace/default/banking_landing/topic=bank-transactions`
- Bronze: `banking_bronze.bronze_events`
- Silver: `banking_silver.fact_transactions`
- Transactions mart: `banking_gold.fact_transactions`
- Customer risk mart: `banking_gold.customer_risk_summary`
- Fraud history: `banking_gold.fact_fraud_alerts`
- Recent fraud view: `banking_gold.fraud_dashboard_recent`
- Consolidated dashboard activity: `banking_gold.dashboard_activity`

## Consistent customer IDs

Raw technical IDs remain stable in Bronze/Silver for deduplication. Every reporting-facing Gold, fraud, and dashboard table uses the same readable format:

`<Indian_Name>_<raw_customer_id>`

Example: `Aditi_Sharma_CUST_0000001`.

## Dashboard design

The consolidated dashboard should use `banking_gold.dashboard_activity` for transaction visuals and `banking_gold.fraud_dashboard_recent` for risk visuals. Both include `event_date`, `days_ago`, and the shared window flags:

- `in_last_7_days`
- `in_last_15_days`
- `in_last_30_days`

Apply one global date-window control to all visuals. Provide 7-day, 15-day, and 30-day choices. The fraud section must include the latest pipeline's highest-risk alerts, severity, score, customer name, formatted customer ID, amount, channel, and detection rule. See [docs/DASHBOARD_DESIGN.md](docs/DASHBOARD_DESIGN.md).

## Copy this project

1. Create a new GitHub repository and copy the files from this repository into it.
2. In Databricks, create or select a workspace Volume and keep the landing path in the notebooks, or change the notebook widget defaults to your Volume path.
3. Run [databricks/sql/00_create_schema.sql](databricks/sql/00_create_schema.sql).
4. Upload the notebooks in `databricks/notebooks` and create the six-task job in the order documented in [databricks/README.md](databricks/README.md).
5. Run one manual test, confirm all tasks succeed, and then enable the daily 10:00 AM IST schedule.
6. Create the dashboard datasets from `banking_gold.dashboard_activity` and `banking_gold.fraud_dashboard_recent`, add the 7/15/30-day filter, publish it, and configure the dashboard email subscription.

No local Kafka broker, Windows service, simulator, or local database is required. Databricks generates and processes the demo data end to end.

## Requirements

The notebooks run on a Databricks Runtime with Apache Spark and Delta Lake. Local Python/Kafka dependencies are intentionally not required. `requirements.txt` is kept only as a marker for deployment tooling.

## Verification

Run the daily job manually once after deployment. The final `dashboard_refresh` task must succeed after `fraud_detect` and `gold_marts`. Confirm that the dashboard shows formatted IDs and that the recent high-risk table contains alerts from the latest run.
