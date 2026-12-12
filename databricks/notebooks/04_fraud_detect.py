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
fallback_names = F.array(*[F.lit(name) for name in ["Aarav Sharma", "Aditi Verma", "Arjun Mehta", "Ananya Patel", "Rohan Iyer", "Priya Nair", "Rahul Reddy", "Meera Menon", "Sahil Kapoor", "Kavya Joshi"]])
customer_name_expr = F.coalesce(
    F.col("payload")["customer_name"],
    F.element_at(fallback_names, (F.pmod(F.hash(F.col("customer_id")), F.lit(10)) + F.lit(1)).cast("int")),
)
customer_display_id_expr = F.concat(
    F.regexp_replace(customer_name_expr, " ", "_"),
    F.lit("_"),
    F.col("customer_id"),
)
risk_score = (
    F.when(F.col("amount_paise") >= 1000000, F.lit(75)).otherwise(F.lit(0))
    + F.when(F.col("payload")["new_device"] == "true", F.lit(15)).otherwise(F.lit(0))
    + F.when(F.col("payload")["new_beneficiary"] == "true", F.lit(18)).otherwise(F.lit(0))
    + F.when(F.col("payload")["location_unusual"] == "true", F.lit(15)).otherwise(F.lit(0))
    + F.when(F.col("payload")["rapid_balance_depletion"] == "true", F.lit(25)).otherwise(F.lit(0))
)

alerts = (
    silver
    .withColumn("customer_name", customer_name_expr)
    .withColumn("customer_display_id", customer_display_id_expr)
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
        "event_id", "transaction_id", F.col("customer_display_id").alias("customer_id"), "customer_name", "account_id", "event_time",
        "amount_paise", "channel", "direction", "status", "risk_score", "severity", "detection_rule",
        "detection_timestamp", "alert_status", "event_date", "source_file", "source_topic", "amount_inr", "payload",
    )
    .dropDuplicates(["event_id", "detection_rule"])
)

if spark.catalog.tableExists(alert_table):
    if "customer_name" not in spark.read.table(alert_table).columns:
        spark.sql(f"ALTER TABLE {alert_table} ADD COLUMNS (customer_name STRING)")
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

# Migrate older alert rows that still contain the raw CUST_* identifier.
# The raw ID remains available in Silver for deduplication, while every
# reporting-facing layer uses the same human-readable name_CUST_* format.
customer_id_mapping = (
    silver
    .withColumn("customer_name", customer_name_expr)
    .withColumn("display_customer_id", customer_display_id_expr)
    .select(F.col("customer_id").alias("raw_customer_id"), "display_customer_id", "customer_name")
    .dropDuplicates(["raw_customer_id"])
)
customer_id_mapping.createOrReplaceTempView("customer_id_mapping")
spark.sql(f"""
    MERGE INTO {alert_table} AS target
    USING customer_id_mapping AS source
    ON target.customer_id = source.raw_customer_id
    WHEN MATCHED THEN UPDATE SET
      target.customer_id = source.display_customer_id,
      target.customer_name = source.customer_name
""")

# Dashboard-ready fraud model: latest pipeline's high-risk alerts plus date
# windows that can be used as global 7/15/30 day filters on every visual.
all_alerts = (
    spark.read.table(alert_table)
    .withColumn("event_date", F.to_date("event_time"))
    .withColumn("days_ago", F.datediff(F.current_date(), F.to_date("event_time")))
    .withColumn("in_last_7_days", F.col("days_ago").between(0, 6))
    .withColumn("in_last_15_days", F.col("days_ago").between(0, 14))
    .withColumn("in_last_30_days", F.col("days_ago").between(0, 29))
)
latest_detection = all_alerts.agg(F.max("detection_timestamp").alias("latest_detection")).first()["latest_detection"]
recent_alerts = all_alerts.withColumn(
    "is_latest_pipeline",
    F.col("detection_timestamp") >= F.lit(latest_detection),
)
recent_alerts.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("banking_gold.fraud_dashboard_recent")

if spark.catalog.tableExists("banking_gold.fact_transactions"):
    transactions = spark.read.table("banking_gold.fact_transactions")
    fraud_projection = all_alerts.select(
        "event_id", "risk_score", "severity", "detection_rule", "alert_status",
    ).dropDuplicates(["event_id"])
    dashboard_activity = (
        transactions.join(fraud_projection, on="event_id", how="left")
        .withColumn("is_fraud", F.col("risk_score").isNotNull())
        .withColumn("days_ago", F.datediff(F.current_date(), F.to_date("event_date")))
        .withColumn("in_last_7_days", F.col("days_ago").between(0, 6))
        .withColumn("in_last_15_days", F.col("days_ago").between(0, 14))
        .withColumn("in_last_30_days", F.col("days_ago").between(0, 29))
    )
    dashboard_activity.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("banking_gold.dashboard_activity")

print(f"Incremental fraud detection completed. Alerts merged into {alert_table}")
print("Dashboard tables refreshed: banking_gold.fraud_dashboard_recent and banking_gold.dashboard_activity")
