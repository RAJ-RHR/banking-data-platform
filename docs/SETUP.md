# Databricks setup

This project requires a Databricks workspace with serverless Spark and a writable Volume. No local Kafka, Java, Python service, or SMTP credential is required for the core pipeline.

Run `databricks/sql/00_create_schema.sql`, upload the notebooks, configure the landing and checkpoint paths, and create the six-task daily job described in `databricks/README.md`.

The primary email path is the Databricks dashboard subscription. The optional `05_email_report.py` notebook requires a Databricks secret scope and should only be enabled when SMTP credentials are intentionally configured.
