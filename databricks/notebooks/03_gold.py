# Databricks notebook source
from pyspark.sql.functions import array, avg, coalesce, col, concat, count, date_format, element_at, hash, lit, pmod, regexp_replace, sum as spark_sum

dbutils.widgets.text("silver_table", "banking_silver.fact_transactions", "Silver table")
dbutils.widgets.text("gold_schema", "banking_gold", "Gold schema")

silver_table = dbutils.widgets.get("silver_table")
gold_schema = dbutils.widgets.get("gold_schema")
silver = spark.read.table(silver_table)
fallback_names = array(*[lit(name) for name in ["Aarav Sharma", "Aditi Verma", "Arjun Mehta", "Ananya Patel", "Rohan Iyer", "Priya Nair", "Rahul Reddy", "Meera Menon", "Sahil Kapoor", "Kavya Joshi"]])
customer_name_expr = coalesce(col("payload")["customer_name"], element_at(fallback_names, (pmod(hash(col("customer_id")), lit(10)) + lit(1)).cast("int")))
normalized_customer_id_expr = regexp_replace(regexp_replace(col("customer_id"), "^_+", ""), "(?i)CUS_", "CUST_")
customer_display_id_expr = regexp_replace(concat(regexp_replace(customer_name_expr, " ", "_"), lit("_"), normalized_customer_id_expr), "__CUST_", "_CUST_")

transactions = silver.select("event_id", "transaction_id", customer_display_id_expr.alias("customer_id"), customer_name_expr.alias("customer_name"), "account_id", "event_time", "amount_paise", "status", "channel", "direction", "payload", "source_topic")
transactions.createOrReplaceTempView("silver_transactions")

fact_transactions = (transactions
    .withColumn("amount_inr", col("amount_paise") / 100.0)
    .withColumn("event_date", date_format("event_time", "yyyy-MM-dd")))
fact_transactions.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{gold_schema}.fact_transactions")

# Fraud alerts are produced by 04_fraud_detect.py with an incremental Delta MERGE.
# Keeping alert writes in a separate task prevents this Gold refresh from
# overwriting alert history on every scheduled run.

(fact_transactions.groupBy("event_date", "channel")
    .agg(count("transaction_id").alias("transaction_count"), spark_sum("amount_inr").alias("transaction_value_inr"))
    .write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{gold_schema}.daily_transaction_summary"))

(fact_transactions.groupBy("customer_id", "customer_name")
    .agg(count("transaction_id").alias("transaction_count"), spark_sum("amount_inr").alias("transaction_value_inr"), avg("amount_inr").alias("avg_transaction_value_inr"))
    .write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{gold_schema}.customer_risk_summary"))
