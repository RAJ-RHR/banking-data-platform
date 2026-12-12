# Databricks runbook

1. Run `databricks/sql/00_create_schema.sql`.
2. Upload the six notebooks in `databricks/notebooks`.
3. Create the tasks in this order: `generate_events`, `bronze_ingest`, `silver_transform`, `fraud_detect`, `gold_marts`, `dashboard_refresh`.
4. Set the landing Volume and checkpoint widgets.
5. Run the job manually once and verify every task.
6. Publish the dashboard using `banking_gold.dashboard_activity` and `banking_gold.fraud_dashboard_recent`.
7. Add the 7/15/30-day global filter and subscribe `rajhansraj2000@gmail.com`.
8. Enable the daily 10:00 AM IST schedule.
