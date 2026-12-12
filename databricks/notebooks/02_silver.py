# Databricks notebook source
from pyspark.sql.functions import col, current_timestamp, from_json, lit, to_timestamp
from pyspark.sql.types import LongType, MapType, StringType, StructField, StructType

dbutils.widgets.text("bronze_table", "banking_bronze.bronze_events", "Bronze table")
dbutils.widgets.text("silver_table", "banking_silver.fact_transactions", "Silver table")
dbutils.widgets.text("quarantine_table", "banking_silver.quarantine_events", "Quarantine table")
dbutils.widgets.text("checkpoint_root", "", "Checkpoint root")

bronze_table = dbutils.widgets.get("bronze_table")
silver_table = dbutils.widgets.get("silver_table")
quarantine_table = dbutils.widgets.get("quarantine_table")

event_schema = StructType([
    StructField("event_id", StringType()),
    StructField("correlation_id", StringType()),
    StructField("schema_version", LongType()),
    StructField("event_time", StringType()),
    StructField("ingestion_time", StringType()),
    StructField("payload", MapType(StringType(), StringType()))
])

bronze = spark.read.table(bronze_table)
parsed = bronze.withColumn("event", from_json(col("raw_payload"), event_schema))
silver = parsed.select(
    col("event.event_id").alias("event_id"),
    col("event.correlation_id").alias("correlation_id"),
    col("event.schema_version").alias("schema_version"),
    col("event.event_time").alias("event_time_raw"),
    to_timestamp(col("event.event_time")).alias("event_time"),
    to_timestamp(col("event.ingestion_time")).alias("source_ingestion_time"),
    col("event.payload").alias("payload"),
    col("raw_payload"), col("source_topic"), col("source_file"), col("ingestion_timestamp")
)

normalized = (silver
    .withColumn("transaction_id", col("payload")["transaction_id"])
    .withColumn("account_id", col("payload")["account_id"])
    .withColumn("customer_id", col("payload")["customer_id"])
    .withColumn("customer_name", col("payload")["customer_name"])
    .withColumn("amount_paise", col("payload")["amount_paise"].cast("long"))
    .withColumn("status", col("payload")["status"])
    .withColumn("channel", col("payload")["channel"])
    .withColumn("direction", col("payload")["direction"])
)

clean = normalized.filter(
    col("event_id").isNotNull() & col("transaction_id").isNotNull() &
    col("account_id").isNotNull() & col("customer_id").isNotNull() &
    col("event_time").isNotNull() & (col("amount_paise") > 0)
)
rejected = normalized.filter(
    col("event_id").isNull() | col("transaction_id").isNull() |
    col("account_id").isNull() | col("customer_id").isNull() |
    col("event_time").isNull() | (col("amount_paise") <= 0)
).withColumn("rejection_reason", lit("missing event identity, payload, or event timestamp")).withColumn("quarantined_at", current_timestamp())

if spark.catalog.tableExists(silver_table):
    existing_ids = spark.read.table(silver_table).select("event_id").where(col("event_id").isNotNull()).dropDuplicates()
    clean = clean.join(existing_ids, on="event_id", how="left_anti")

clean.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(silver_table)
rejected.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(quarantine_table)

print(f"Incremental silver load completed: {clean.count()} new events; quarantined: {rejected.count()}")

