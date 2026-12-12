from __future__ import annotations

import argparse
import json
import os
import smtplib
from email.message import EmailMessage
from pathlib import Path


def send_alert(alert: dict, queue_path: Path, min_score: int = 70) -> str:
    queue_path.parent.mkdir(parents=True, exist_ok=True)
    if int(alert.get("risk_score", 0)) < min_score:
        return "below_threshold"
    host = os.getenv("SMTP_HOST", "").strip()
    recipient = os.getenv("SMTP_TO", "").strip()
    message = EmailMessage()
    message["Subject"] = f"Synthetic banking fraud alert: {alert.get('severity')}"
    message["From"] = os.getenv("SMTP_FROM", "synthetic-alerts@example.invalid")
    message["To"] = recipient or "not-configured@example.invalid"
    message.set_content(json.dumps({"transaction_id": alert.get("transaction_id"), "customer_id": alert.get("customer_id"), "customer_name": alert.get("customer_name"), "amount": alert.get("amount_paise"), "risk_score": alert.get("risk_score"), "severity": alert.get("severity"), "reason": alert.get("reason")}, indent=2))
    if not host:
        with queue_path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps({"status": "QUEUED", "alert": alert}, sort_keys=True) + "\n")
        return "queued"
    try:
        with smtplib.SMTP(host, int(os.getenv("SMTP_PORT", "587")), timeout=15) as smtp:
            smtp.starttls()
            username = os.getenv("SMTP_USERNAME", "")
            if username:
                smtp.login(username, os.getenv("SMTP_PASSWORD", ""))
            smtp.send_message(message)
        return "sent"
    except Exception as exc:
        with queue_path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps({"status": "FAILED", "error": str(exc), "alert": alert}, sort_keys=True) + "\n")
        return "failed"


def main() -> None:
    parser = argparse.ArgumentParser(description="Queue or send a single synthetic fraud alert")
    parser.add_argument("alert_json")
    parser.add_argument("--queue", default="data/alert_notification_queue.ndjson")
    parser.add_argument("--min-score", type=int, default=int(os.getenv("FRAUD_ALERT_MIN_SCORE", "70")))
    args = parser.parse_args()
    alert = json.loads(Path(args.alert_json).read_text(encoding="utf-8"))
    print(send_alert(alert, Path(args.queue), args.min_score))


if __name__ == "__main__":
    main()
