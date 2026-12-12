# Databricks notebook source
from pyspark.sql.functions import avg, col, count, current_timestamp, date_format, sum as spark_sum, when

dbutils.widgets.text("silver_table", "banking_silver.fact_transactions", "Silver table")
dbutils.widgets.text("gold_schema", "banking_gold", "Gold schema")

silver_table = dbutils.widgets.get("silver_table")
gold_schema = dbutils.widgets.get("gold_schema")
silver = spark.read.table(silver_table)

transactions = silver.select("event_id", "transaction_id", "customer_id", "account_id", "event_time", "amount_paise", "status", "channel", "direction", "payload", "source_topic")
transactions.createOrReplaceTempView("silver_transactions")

fact_transactions = (transactions
    .withColumn("amount_inr", col("amount_paise") / 100.0)
    .withColumn("event_date", date_format("event_time", "yyyy-MM-dd")))
fact_transactions.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{gold_schema}.fact_transactions")

fraud = (fact_transactions
    .withColumn("risk_score", when(col("amount_paise") >= 1000000, 75).otherwise(0) + when(col("payload")["new_device"] == "true", 15).otherwise(0) + when(col("payload")["new_beneficiary"] == "true", 18).otherwise(0) + when(col("payload")["location_unusual"] == "true", 15).otherwise(0))
    .withColumn("severity", when(col("risk_score") >= 90, "CRITICAL").when(col("risk_score") >= 70, "HIGH").when(col("risk_score") >= 40, "MEDIUM").otherwise("LOW"))
    .filter(col("risk_score") >= 40)
    .withColumn("detection_rule", when(col("amount_paise") >= 1000000, "UNUSUALLY_HIGH_AMOUNT").otherwise("COMPOSITE_RULE"))
    .withColumn("detection_timestamp", current_timestamp())
    .withColumn("alert_status", col("payload")["alert_status"]))
fraud.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{gold_schema}.fact_fraud_alerts")

(fact_transactions.groupBy("event_date", "channel")
    .agg(count("transaction_id").alias("transaction_count"), spark_sum("amount_inr").alias("transaction_value_inr"))
    .write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{gold_schema}.daily_transaction_summary"))

(fact_transactions.groupBy("customer_id")
    .agg(count("transaction_id").alias("transaction_count"), spark_sum("amount_inr").alias("transaction_value_inr"), avg("amount_inr").alias("avg_transaction_value_inr"))
    .write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{gold_schema}.customer_risk_summary"))
