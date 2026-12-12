from __future__ import annotations

import argparse
import json
import uuid
from collections import defaultdict, deque
from datetime import datetime, timezone
from pathlib import Path

from alerts.notifier import send_alert
from fraud.rules import FraudAlert, evaluate_transaction
from source_simulator.database import connect, initialize_schema, transaction


def detect_from_landing(db_path: str, landing_root: Path, queue_path: Path, min_score: int = 70) -> dict[str, int]:
    conn = connect(db_path)
    initialize_schema(conn)
    recent: dict[str, deque[dict]] = defaultdict(lambda: deque(maxlen=100))
    scanned = 0
    alerts_created = 0
    notifications = 0
    for path in sorted(landing_root.rglob("*.ndjson")):
        with path.open("r", encoding="utf-8") as handle:
            for line in handle:
                if not line.strip():
                    continue
                envelope = json.loads(line)
                payload = envelope.get("payload", {})
                account_id = payload.get("account_id")
                if not account_id or not payload.get("transaction_id"):
                    continue
                scanned += 1
                alerts = evaluate_transaction(payload, recent[account_id])
                for alert in alerts:
                    alert_id = f"ALR_{envelope['event_id']}_{alert.detection_rule}"
                    with transaction(conn):
                        before = conn.total_changes
                        conn.execute("""INSERT OR IGNORE INTO fraud_alerts
                            (alert_id,event_id,transaction_id,customer_id,account_id,amount_paise,detection_rule,
                             risk_score,severity,detection_timestamp,alert_status,reason)
                            VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""", (alert_id, envelope["event_id"], alert.transaction_id, alert.customer_id, alert.account_id, int(payload.get("amount_paise", 0)), alert.detection_rule, alert.risk_score, alert.severity, alert.detection_timestamp, "PENDING", alert.reason))
                        inserted = conn.total_changes > before
                    if not inserted:
                        continue
                    alerts_created += 1
                    delivery = send_alert({"alert_id": alert_id, "transaction_id": alert.transaction_id, "customer_id": alert.customer_id, "customer_name": payload.get("customer_name"), "account_id": alert.account_id, "amount_paise": int(payload.get("amount_paise", 0)), "risk_score": alert.risk_score, "severity": alert.severity, "reason": alert.reason}, queue_path, min_score)
                    if delivery in {"queued", "sent", "failed"}:
                        with transaction(conn):
                            conn.execute("INSERT OR REPLACE INTO notification_history(alert_id,delivery_status,attempted_at,error_message) VALUES (?,?,?,?)", (alert_id, delivery.upper(), datetime.now(timezone.utc).isoformat(timespec="milliseconds"), None if delivery != "failed" else "SMTP delivery failed; see queue log"))
                        notifications += 1
                recent[account_id].append(payload)
    conn.close()
    return {"transactions_scanned": scanned, "alerts_created": alerts_created, "notifications_recorded": notifications}


def main() -> None:
    parser = argparse.ArgumentParser(description="Apply explainable fraud rules to landed transaction events")
    parser.add_argument("--db", default="data/banking.sqlite3")
    parser.add_argument("--landing-root", default="data/landing")
    parser.add_argument("--queue", default="data/alert_notification_queue.ndjson")
    parser.add_argument("--min-score", type=int, default=70)
    args = parser.parse_args()
    print(detect_from_landing(args.db, Path(args.landing_root), Path(args.queue), args.min_score))


if __name__ == "__main__":
    main()
