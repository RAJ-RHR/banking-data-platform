-- Replace the catalog/schema names with the names available in the user's Free Edition workspace.
CREATE SCHEMA IF NOT EXISTS banking_bronze;
CREATE SCHEMA IF NOT EXISTS banking_silver;
CREATE SCHEMA IF NOT EXISTS banking_gold;
CREATE SCHEMA IF NOT EXISTS banking_monitoring;

CREATE TABLE IF NOT EXISTS banking_monitoring.reconciliation_runs (
  run_id STRING,
  batch_id STRING,
  source_record_count BIGINT,
  bronze_record_count BIGINT,
  silver_valid_count BIGINT,
  silver_rejected_count BIGINT,
  gold_record_count BIGINT,
  duplicate_count BIGINT,
  failed_processing_count BIGINT,
  processing_duration_ms BIGINT,
  reconciliation_status STRING,
  created_at TIMESTAMP
) USING DELTA;
