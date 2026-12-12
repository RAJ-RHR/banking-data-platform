# Databricks Free Edition deployment

The notebooks in this folder are Databricks source files (`# Databricks notebook source`). They are intentionally parameterized; the repository does not contain a workspace URL, token, catalog name, or paid cloud resource.

## Deployment order

1. Create or choose a supported Free Edition landing location/Volume in the Databricks UI.
2. Upload or sync the NDJSON files produced by `ingestion_bridge/landing_bridge.py` into that location.
3. Run `sql/00_create_schema.sql` after choosing the target catalog/schema names.
4. Run `notebooks/01_bronze.py`, then `02_silver.py`, then `03_gold.py`.
5. Validate `sql/reconciliation.sql` and expose the Gold tables to Databricks SQL or Power BI.

`01_bronze.py` supports `cloudFiles` (Auto Loader) when available. Set its `ingest_format` widget to `text` for the checkpointed file-stream fallback if the Free Edition workspace does not expose Auto Loader. The notebooks never assume that Databricks can connect to the laptop's `127.0.0.1:9092` Kafka listener.
