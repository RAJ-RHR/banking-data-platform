# Consolidated Banking Operations dashboard

Use two Gold datasets:

- `banking_gold.dashboard_activity`: transaction, customer, amount, channel, status, fraud flag, severity, and date-window fields.
- `banking_gold.fraud_dashboard_recent`: fraud alerts with formatted customer ID, risk score, severity, detection rule, status, and latest-pipeline marker.

## Global filters

Add a single dashboard parameter or filter named `Reporting window` with exactly these choices:

- Last 7 days: `in_last_7_days = true`
- Last 15 days: `in_last_15_days = true`
- Last 30 days: `in_last_30_days = true`

Apply one global date-window control to every chart, KPI, table, and the latest high-risk section. Keep `event_date` available for an optional calendar range drill-down.

## Layout

### Executive row

Total transactions, transaction value, total customers, fraud alerts, high-risk alerts, critical alerts, and average risk score.

### Transaction row

Daily transaction trend, channel mix, debit versus credit, success versus failure, transaction value by day, and top customer names.

### Fraud row

Latest pipeline high-risk table sorted by `risk_score DESC, event_time DESC`, showing `customer_name`, formatted `customer_id`, transaction ID, amount, severity, risk score, channel, rule, and event time. Add severity distribution, detection-rule breakdown, and daily fraud-alert trend.

The high-risk table must filter `is_latest_pipeline = true` so the most recent successful pipeline run is visible first. The 7/15/30-day selector still limits the table and all charts.

### Detail row

Customer and transaction detail table with formatted IDs, status, amount, event date, fraud status, and investigation status.

## Customer ID rule

Never display raw `CUST_*` in dashboard-facing visuals. Use the Gold `customer_id` value, which is always in the form `Indian_Name_CUST_*`.
