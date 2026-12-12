from __future__ import annotations

import json

from fraud.detect import detect_from_landing
from source_simulator.database import connect, initialize_schema


def test_landed_high_risk_event_creates_alert_and_queues_notification(tmp_path, monkeypatch):
    db = tmp_path / "banking.sqlite3"
    landing = tmp_path / "landing" / "topic=bank-transactions" / "event_date=2026-12-12" / "events.ndjson"
    landing.parent.mkdir(parents=True)
    event = {"event_id": "evt-1", "payload": {"transaction_id": "txn-1", "account_id": "A1", "customer_id": "C1", "amount_paise": 1_250_000, "event_time": "2026-12-12T12:00:00+00:00", "new_beneficiary": True, "new_device": True, "location_unusual": True, "rapid_balance_depletion": True}}
    landing.write_text(json.dumps(event) + "\n", encoding="utf-8")
    monkeypatch.delenv("SMTP_HOST", raising=False)
    result = detect_from_landing(str(db), landing.parents[3], tmp_path / "queue.ndjson")
    assert result["alerts_created"] == 5
    conn = connect(db)
    initialize_schema(conn)
    assert conn.execute("SELECT COUNT(*) FROM fraud_alerts").fetchone()[0] == 5
    assert conn.execute("SELECT COUNT(*) FROM notification_history").fetchone()[0] == 4
    conn.close()
