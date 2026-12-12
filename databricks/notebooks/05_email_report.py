# Databricks notebook source
"""Email a daily synthetic banking dashboard summary after the pipeline."""

import smtplib
from datetime import datetime
from email.message import EmailMessage

from pyspark.sql import functions as F

DEFAULT_RECIPIENT = "rajhansraj2000@gmail.com"
DEFAULT_ALERT_TABLE = "banking_gold.fact_fraud_alerts"
DEFAULT_TRANSACTION_TABLE = "banking_gold.fact_transactions"
DEFAULT_SECRET_SCOPE = "banking-platform-email"

for name, default, label in [
    ("recipient", DEFAULT_RECIPIENT, "Report recipient"),
    ("alert_table", DEFAULT_ALERT_TABLE, "Fraud alert table"),
    ("transaction_table", DEFAULT_TRANSACTION_TABLE, "Transaction table"),
    ("secret_scope", DEFAULT_SECRET_SCOPE, "Databricks secret scope"),
]:
    try:
        dbutils.widgets.get(name)
    except Exception:
        dbutils.widgets.text(name, default, label)

recipient = dbutils.widgets.get("recipient") or DEFAULT_RECIPIENT
alert_table = dbutils.widgets.get("alert_table") or DEFAULT_ALERT_TABLE
transaction_table = dbutils.widgets.get("transaction_table") or DEFAULT_TRANSACTION_TABLE
secret_scope = dbutils.widgets.get("secret_scope") or DEFAULT_SECRET_SCOPE

transactions = spark.read.table(transaction_table)
alerts = spark.read.table(alert_table)
latest_date = transactions.select(F.max("event_date").alias("latest_date")).first()["latest_date"]
latest_transactions = transactions.filter(F.col("event_date") == latest_date)
latest_alerts = alerts.filter(F.col("event_date") == latest_date)

metrics = {
    "report_date": str(latest_date),
    "transactions": latest_transactions.count(),
    "transaction_value_inr": float(latest_transactions.agg(F.sum("amount_inr")).first()[0] or 0),
    "fraud_alerts": latest_alerts.count(),
    "critical_alerts": latest_alerts.filter(F.col("severity") == "CRITICAL").count(),
    "high_alerts": latest_alerts.filter(F.col("severity") == "HIGH").count(),
}

body = "\n".join([
    "Synthetic Banking Operations — daily pipeline report",
    f"Report date: {metrics['report_date']}",
    f"Transactions processed: {metrics['transactions']:,}",
    f"Transaction value (INR): {metrics['transaction_value_inr']:,.2f}",
    f"Fraud alerts: {metrics['fraud_alerts']:,}",
    f"Critical alerts: {metrics['critical_alerts']:,}",
    f"High alerts: {metrics['high_alerts']:,}",
    "\nAll data in this report is synthetic demonstration data.",
])

try:
    smtp_host = dbutils.secrets.get(secret_scope, "smtp_host")
    smtp_port = int(dbutils.secrets.get(secret_scope, "smtp_port"))
    smtp_username = dbutils.secrets.get(secret_scope, "smtp_username")
    smtp_password = dbutils.secrets.get(secret_scope, "smtp_password")
    smtp_from = dbutils.secrets.get(secret_scope, "smtp_from")
except Exception as exc:
    print(f"Report generated but email credentials are not configured: {exc}")
    print(body)
    raise RuntimeError("Create the documented Databricks secret scope before enabling email delivery") from exc

message = EmailMessage()
message["Subject"] = f"Banking Operations daily report — {metrics['report_date']}"
message["From"] = smtp_from
message["To"] = recipient
message.set_content(body)
with smtplib.SMTP(smtp_host, smtp_port, timeout=20) as smtp:
    smtp.starttls()
    smtp.login(smtp_username, smtp_password)
    smtp.send_message(message)

print(f"Sent daily dashboard report to {recipient} at {datetime.now().isoformat(timespec='seconds')}")
