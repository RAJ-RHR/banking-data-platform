from __future__ import annotations

import argparse
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaConsumer

from source_simulator.config import settings


TOPICS = ["bank-customers", "bank-accounts", "bank-transactions", "bank-payments", "bank-cards", "bank-loans", "bank-kyc", "bank-beneficiaries", "bank-fraud-alerts"]


def landing_path(root: Path, topic: str, event_time: str) -> Path:
    date = event_time[:10]
    hour = event_time[11:13] if len(event_time) > 12 else "00"
    path = root / f"topic={topic}" / f"event_date={date}" / f"event_hour={hour}" / "events.ndjson"
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def consume(root: Path, bootstrap: str, group_id: str, max_messages: int | None = None, dedup_db: Path | None = None) -> int:
    root.mkdir(parents=True, exist_ok=True)
    dedup_db = dedup_db or (root / "dedup.sqlite3")
    dedup_db.parent.mkdir(parents=True, exist_ok=True)
    dedup = sqlite3.connect(dedup_db)
    dedup.execute("CREATE TABLE IF NOT EXISTS landed_events (event_id TEXT PRIMARY KEY, landed_at TEXT NOT NULL)")
    dedup.commit()
    consumer = KafkaConsumer(*TOPICS, bootstrap_servers=bootstrap, group_id=group_id, enable_auto_commit=False, auto_offset_reset="earliest", key_deserializer=lambda x: x.decode() if x else None, value_deserializer=lambda x: json.loads(x.decode("utf-8")))
    processed = 0
    try:
        for message in consumer:
            event = message.value
            event_id = event.get("event_id")
            if event_id:
                existing = dedup.execute("SELECT 1 FROM landed_events WHERE event_id=?", (event_id,)).fetchone()
                if existing:
                    consumer.commit()
                    continue
            envelope = {"source_topic": message.topic, "partition": message.partition, "offset": message.offset, "landing_time": datetime.now(timezone.utc).isoformat(timespec="milliseconds"), **event}
            path = landing_path(root, message.topic, event.get("event_time", datetime.now(timezone.utc).isoformat()))
            with path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(envelope, separators=(",", ":"), sort_keys=True) + "\n")
            if event_id:
                dedup.execute("INSERT OR IGNORE INTO landed_events(event_id, landed_at) VALUES (?,?)", (event_id, envelope["landing_time"]))
                dedup.commit()
            consumer.commit()
            processed += 1
            if max_messages is not None and processed >= max_messages:
                break
    finally:
        consumer.close()
        dedup.close()
    return processed


def main() -> None:
    parser = argparse.ArgumentParser(description="Land Kafka events as replayable NDJSON files")
    parser.add_argument("--root", default=str(settings.landing_root))
    parser.add_argument("--bootstrap", default=settings.kafka_bootstrap_servers)
    parser.add_argument("--group-id", default=settings.kafka_group_id)
    parser.add_argument("--max-messages", type=int)
    parser.add_argument("--dedup-db")
    args = parser.parse_args()
    count = consume(Path(args.root), args.bootstrap, args.group_id, args.max_messages, Path(args.dedup_db) if args.dedup_db else None)
    print(f"Landed {count} Kafka events under {args.root}")


if __name__ == "__main__":
    main()
