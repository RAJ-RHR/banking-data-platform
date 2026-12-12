# Databricks troubleshooting

## No new events

Confirm that the generator task wrote files under `/Volumes/workspace/default/banking_landing/topic=bank-transactions` and that the Bronze checkpoint is writable. Auto Loader intentionally skips files already recorded in its checkpoint.

## Duplicate events

Bronze deduplicates by `source_file + raw_payload`; Silver deduplicates by `event_id`. Do not delete checkpoints during normal operation.

## Fraud table still shows raw IDs

Rerun `fraud_detect` after `gold_marts`. The notebook migrates existing alert rows using the Silver customer mapping and writes the formatted `Indian_Name_CUST_*` value to the fraud table and dashboard-ready views.

## Dashboard shows old values

Run the complete job, confirm `fraud_detect` and `gold_marts` succeeded, then refresh the published dashboard. Use `banking_gold.dashboard_activity` and `banking_gold.fraud_dashboard_recent` as the datasets and apply the shared 7/15/30-day filter.

## Email not received

The dashboard snapshot is sent only after `dashboard_refresh` succeeds. Confirm that `rajhansraj2000@gmail.com` is subscribed to the published dashboard. The optional SMTP notebook needs a Databricks secret scope and is not required for the dashboard subscription.
