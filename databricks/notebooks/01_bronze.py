# Databricks notebook source
from pyspark.sql.functions import col, current_timestamp, regexp_extract

dbutils.widgets.text("landing_path", "", "Landing path")
dbutils.widgets.text("checkpoint_root", "", "Checkpoint root")
dbutils.widgets.text("ingest_format", "cloudFiles", "cloudFiles or text")
dbutils.widgets.text("bronze_table", "banking_bronze.bronze_events", "Bronze table")

landing_path = dbutils.widgets.get("landing_path")
checkpoint_root = dbutils.widgets.get("checkpoint_root")
ingest_format = dbutils.widgets.get("ingest_format")
bronze_table = dbutils.widgets.get("bronze_table")
if not landing_path or not checkpoint_root:
    raise ValueError("landing_path and checkpoint_root widgets are required")

reader = spark.readStream.format(ingest_format)
if ingest_format == "cloudFiles":
    reader = (reader.option("cloudFiles.format", "text")
                    .option("cloudFiles.schemaLocation", f"{checkpoint_root}/bronze-schema"))
raw = reader.load(landing_path)

bronze = raw.select(
    raw["value"].alias("raw_payload"),
    col("_metadata.file_path").alias("source_file"),
    regexp_extract(col("_metadata.file_path"), r"topic=([^/]+)", 1).alias("source_topic"),
    current_timestamp().alias("ingestion_timestamp"))

(bronze.writeStream
    .format("delta")
    .option("checkpointLocation", f"{checkpoint_root}/bronze-checkpoint")
    .outputMode("append")
    .trigger(availableNow=True)
    .toTable(bronze_table))
