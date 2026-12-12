# Databricks notebook source
from delta.tables import DeltaTable
from pyspark.sql.functions import col, current_timestamp, regexp_extract

DEFAULT_LANDING_PATH = "/Volumes/workspace/default/banking_landing/topic=bank-transactions"
DEFAULT_CHECKPOINT_ROOT = "/Volumes/workspace/default/banking_landing/_checkpoints"
DEFAULT_BRONZE_TABLE = "banking_bronze.bronze_events"

# Job parameters are exposed as notebook widgets. Create them only for manual runs.
for name, default, label in [
    ("landing_path", DEFAULT_LANDING_PATH, "Landing path"),
    ("checkpoint_root", DEFAULT_CHECKPOINT_ROOT, "Checkpoint root"),
    ("bronze_table", DEFAULT_BRONZE_TABLE, "Bronze table"),
]:
    try:
        dbutils.widgets.get(name)
    except Exception:
        dbutils.widgets.text(name, default, label)

landing_path = dbutils.widgets.get("landing_path") or DEFAULT_LANDING_PATH
checkpoint_root = dbutils.widgets.get("checkpoint_root") or DEFAULT_CHECKPOINT_ROOT
if checkpoint_root.rstrip("/") == "/Volumes/workspace/default/banking_checkpoints":
    checkpoint_root = DEFAULT_CHECKPOINT_ROOT
bronze_table = dbutils.widgets.get("bronze_table") or DEFAULT_BRONZE_TABLE

# Auto Loader discovers only new files after the checkpoint is established.
raw_stream = (
    spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "text")
        .option("cloudFiles.includeExistingFiles", "true")
        .option("cloudFiles.schemaLocation", f"{checkpoint_root.rstrip('/')}/bronze-schema")
        .load(landing_path)
)

bronze = raw_stream.select(
    raw_stream["value"].alias("raw_payload"),
    col("_metadata.file_path").alias("source_file"),
    regexp_extract(col("_metadata.file_path"), r"topic=([^/]+)", 1).alias("source_topic"),
    current_timestamp().alias("ingestion_timestamp"),
)


def merge_bronze(batch_df, batch_id):
    # Idempotent merge protects against duplicates during retries or checkpoint recovery.
    batch_df = batch_df.select("raw_payload", "source_file", "source_topic", "ingestion_timestamp")
    if spark.catalog.tableExists(bronze_table):
        target = DeltaTable.forName(spark, bronze_table)
        (
            target.alias("t")
                .merge(
                    batch_df.alias("s"),
                    "t.source_file = s.source_file AND t.raw_payload = s.raw_payload",
                )
                .whenNotMatchedInsertAll()
                .execute()
        )
    else:
        batch_df.write.format("delta").mode("append").saveAsTable(bronze_table)


query = (
    bronze.writeStream
        .foreachBatch(merge_bronze)
        .option("checkpointLocation", f"{checkpoint_root.rstrip('/')}/bronze-autoloader-checkpoint")
        .trigger(availableNow=True)
        .start()
)

query.awaitTermination()
print(
    "Incremental idempotent Bronze load completed. "
    f"Source={landing_path}; Table={bronze_table}; "
    f"Checkpoint={checkpoint_root.rstrip('/')}/bronze-autoloader-checkpoint"
)

