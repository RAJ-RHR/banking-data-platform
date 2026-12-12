# Databricks notebook source
from delta.tables import DeltaTable
from pyspark.sql import functions as F

DEFAULT_SILVER_TABLE = "banking_silver.fact_transactions"
DEFAULT_ALERT_TABLE = "banking_gold.fact_fraud_alerts"

for name, default, label in [
    ("silver_table", DEFAULT_SILVER_TABLE, "Silver table"),
    ("alert_table", DEFAULT_ALERT_TABLE, "Fraud alert table"),
]:
    try:
        dbutils.widgets.get(name)
    except Exception:
        dbutils.widgets.text(name, default, label)

silver_table = dbutils.widgets.get("silver_table") or DEFAULT_SILVER_TABLE
alert_table = dbutils.widgets.get("alert_table") or DEFAULT_ALERT_TABLE

silver = spark.read.table(silver_table)
risk_score = (
    F.when(F.col("amount_paise") >= 1000000, F.lit(75)).otherwise(F.lit(0))
    + F.when(F.col("payload")["new_device"] == "true", F.lit(15)).otherwise(F.lit(0))
    + F.when(F.col("payload")["new_beneficiary"] == "true", F.lit(18)).otherwise(F.lit(0))
    + F.when(F.col("payload")["location_unusual"] == "true", F.lit(15)).otherwise(F.lit(0))
    + F.when(F.col("payload")["rapid_balance_depletion"] == "true", F.lit(25)).otherwise(F.lit(0))
)

alerts = (
    silver
    .withColumn("risk_score_raw", risk_score)
    .withColumn("risk_score", F.least(F.col("risk_score_raw"), F.lit(100)))
    .filter(F.col("risk_score") >= 40)
    .withColumn("severity", F.when(F.col("risk_score") >= 80, F.lit("CRITICAL")).when(F.col("risk_score") >= 60, F.lit("HIGH")).otherwise(F.lit("MEDIUM")))
    .withColumn("detection_rule", F.lit("COMPOSITE_TRANSACTION_RISK"))
    .withColumn("detection_timestamp", F.current_timestamp())
    .withColumn("alert_status", F.coalesce(F.col("payload")["alert_status"], F.lit("PENDING")))
    .withColumn("event_date", F.to_date(F.col("event_time")))
    .withColumn("amount_inr", F.col("amount_paise") / F.lit(100.0))
    .withColumn("source_topic", F.lit("bank-transactions"))
    .select(
        "event_id", "transaction_id", "customer_id", "account_id", "event_time",
        "amount_paise", "channel", "direction", "status", "risk_score", "severity", "detection_rule",
        "detection_timestamp", "alert_status", "event_date", "source_file", "source_topic", "amount_inr", "payload",
    )
    .dropDuplicates(["event_id", "detection_rule"])
)

if spark.catalog.tableExists(alert_table):
    target = DeltaTable.forName(spark, alert_table)
    (
        target.alias("t")
        .merge(
            alerts.alias("s"),
            "t.event_id = s.event_id AND t.detection_rule = s.detection_rule",
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
else:
    alerts.write.format("delta").mode("overwrite").saveAsTable(alert_table)

print(f"Incremental fraud detection completed. Alerts merged into {alert_table}")
