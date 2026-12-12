# Databricks Free Edition deployment

The notebooks in this folder are Databricks source files (`# Databricks notebook source`). They are parameterized and contain no workspace token or secret.

## Automated hourly pipeline

The verified workspace job is `banking_hourly_pipeline`. It runs every hour in the Asia/Kolkata timezone on serverless compute and uses this DAG:

`generate_events` -> `bronze_ingest` -> `silver_transform` -> `{fraud_detect, gold_marts}` -> `dashboard_refresh`

The generator creates 700 synthetic banking events per run under:

`/Volumes/workspace/default/banking_landing/topic=bank-transactions`

The scheduled run therefore creates the files and processes them automatically; no manual upload is required for this Databricks demo path.

Five controlled fraud events are included in every generated batch. The
`fraud_detect` task scores amount and payload risk signals, then incrementally
merges new alerts into `banking_gold.fact_fraud_alerts` using
`event_id + detection_rule`. This preserves alert history across hourly runs.
The `gold_marts` task refreshes the analytical tables without overwriting the
alert table. The published `Banking Operations` dashboard is refreshed by
`dashboard_refresh` only after both `fraud_detect` and `gold_marts` succeed.

## Incremental and idempotent Bronze load

`notebooks/01_bronze.py` uses Auto Loader (`cloudFiles`) with `availableNow=True`. Its durable checkpoint is:

`/Volumes/workspace/default/banking_landing/_checkpoints/bronze-autoloader-checkpoint`

After the first discovery, Auto Loader reads only newly discovered files. `foreachBatch` merges into `banking_bronze.bronze_events` using `source_file + raw_payload` as the idempotency key, so retries or reruns do not insert duplicate events. The existing table schema is preserved, including `ingestion_timestamp`.

## Deployment order

1. Create or choose a supported Free Edition landing location/Volume in the Databricks UI.
2. Run `sql/00_create_schema.sql` after choosing the target catalog/schema names.
3. Upload or sync the notebooks and create the six-task hourly job described above.
4. Validate `sql/reconciliation.sql` and expose the Gold tables to Databricks SQL or Power BI.

The live validation run `79465551502414` completed successfully with all six
tasks successful. The hourly trigger remains enabled for Asia/Kolkata.

The notebooks never assume that Databricks can connect to the laptop's `127.0.0.1:9092` Kafka listener. The local Kafka path and the fully automated Databricks demo path are separate deployment options.

