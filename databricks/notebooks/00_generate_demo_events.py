# Databricks notebook source
from datetime import datetime, timezone

from pyspark.sql import functions as F

DEFAULT_LANDING_PATH = "/Volumes/workspace/default/banking_landing"
DEFAULT_EVENTS_PER_RUN = 700

for name, default, label in [
    ("landing_path", DEFAULT_LANDING_PATH, "Landing path"),
    ("events_per_run", str(DEFAULT_EVENTS_PER_RUN), "Events per run"),
]:
    try:
        dbutils.widgets.get(name)
    except Exception:
        dbutils.widgets.text(name, default, label)

landing_path = dbutils.widgets.get("landing_path") or DEFAULT_LANDING_PATH
events_per_run = int(dbutils.widgets.get("events_per_run") or DEFAULT_EVENTS_PER_RUN)
if events_per_run < 5:
    raise ValueError("events_per_run must be at least 5 so the controlled fraud sample is present")

run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
run_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
run_hour = datetime.now(timezone.utc).strftime("%H")
output_path = f"{landing_path.rstrip('/')}/topic=bank-transactions/event_date={run_date}/event_hour={run_hour}/run={run_id}"

events = spark.range(events_per_run).withColumnRenamed("id", "event_number")
customer_first_names = ["Aarav", "Aditi", "Aditya", "Ananya", "Anika", "Arjun", "Diya", "Ishaan", "Kavya", "Kiran", "Meera", "Nandini", "Neha", "Nikhil", "Pooja", "Pranav", "Rahul", "Riya", "Rohan", "Saanvi", "Sahil", "Shreya", "Siddharth", "Tanvi", "Varun", "Vedant", "Vikram", "Yash", "Zoya", "Anil", "Deepak", "Isha"]
customer_last_names = ["Sharma", "Verma", "Mehta", "Patel", "Iyer", "Nair", "Reddy", "Menon", "Kapoor", "Malhotra", "Bhatia", "Chopra", "Joshi", "Kulkarni", "Deshmukh", "Mishra", "Tiwari", "Agarwal", "Gupta", "Singh", "Khan", "Das", "Chatterjee", "Banerjee", "Rao", "Pillai", "Shah", "Saxena", "Sinha", "Ghosh", "Naidu"]
events = (
    events
    .withColumn("event_id", F.concat(F.lit("EVT_"), F.lit(run_id), F.lit("_"), F.col("event_number")))
    .withColumn("transaction_id", F.concat(F.lit("DBX_TX_"), F.lit(run_id), F.lit("_"), F.col("event_number")))
    .withColumn("account_id", F.concat(F.lit("ACC_"), (F.col("event_number") % 65000).cast("string")))
    .withColumn("customer_id", F.concat(F.lit("CUST_"), (F.col("event_number") % 50000).cast("string")))
    .withColumn("customer_name", F.concat(
        F.element_at(F.array(*[F.lit(name) for name in customer_first_names]), ((F.col("event_number") % len(customer_first_names)) + 1).cast("int")),
        F.lit(" "),
        F.element_at(F.array(*[F.lit(name) for name in customer_last_names]), (((F.col("event_number") / len(customer_first_names)).cast("int") % len(customer_last_names)) + 1).cast("int")),
    ))
    .withColumn("event_time", F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"))
    .withColumn("amount_paise", F.when(F.col("event_number") < 5, F.lit(1250000)).otherwise((F.col("event_number") % 250000) + 1000))
    .withColumn("status", F.when(F.col("event_number") < 4, F.lit("FAILED")).otherwise(F.lit("SUCCESS")))
    .withColumn("channel", F.when((F.col("event_number") % 2) == 0, F.lit("UPI")).otherwise(F.lit("CARD")))
    .withColumn("direction", F.lit("DEBIT"))
    .withColumn("new_device", F.when(F.col("event_number") < 5, F.lit("true")).otherwise(F.lit("false")))
    .withColumn("new_beneficiary", F.when(F.col("event_number") == 4, F.lit("true")).otherwise(F.lit("false")))
    .withColumn("location_unusual", F.when(F.col("event_number") == 4, F.lit("true")).otherwise(F.lit("false")))
    .withColumn("rapid_balance_depletion", F.when(F.col("event_number") == 4, F.lit("true")).otherwise(F.lit("false")))
    .withColumn("alert_status", F.when(F.col("event_number") < 5, F.lit("PENDING")).otherwise(F.lit("")))
)

payload = F.struct(
    F.col("transaction_id").alias("transaction_id"),
    F.col("account_id").alias("account_id"),
    F.col("customer_id").alias("customer_id"),
    F.col("customer_name").alias("customer_name"),
    F.lit("INR").alias("currency"),
    F.col("amount_paise").cast("string").alias("amount_paise"),
    F.col("status").alias("status"),
    F.col("channel").alias("channel"),
    F.col("direction").alias("direction"),
    F.lit("Mumbai").alias("location"),
    F.concat(F.lit("DBXDEV_"), (F.col("event_number") % 5000).cast("string")).alias("device_id"),
    F.col("new_device").alias("new_device"),
    F.col("new_beneficiary").alias("new_beneficiary"),
    F.col("location_unusual").alias("location_unusual"),
    F.col("rapid_balance_depletion").alias("rapid_balance_depletion"),
    F.col("alert_status").alias("alert_status"),
    F.col("event_time").alias("event_time"),
)

envelope = F.struct(
    F.col("event_id").alias("event_id"),
    F.concat(F.lit("CORR_"), F.lit(run_id)).alias("correlation_id"),
    F.lit(1).cast("long").alias("schema_version"),
    F.col("event_time").alias("event_time"),
    F.col("event_time").alias("ingestion_time"),
    payload.alias("payload"),
)

(events.select(F.to_json(envelope).alias("value"))
    .write
    .mode("append")
    .text(output_path))

print(f"Generated {events_per_run} events, including 5 controlled fraud events, at {output_path}")

