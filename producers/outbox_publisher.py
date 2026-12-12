from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

from source_simulator.config import settings
from source_simulator.database import connect, initialize_schema, transaction


def publish_once(conn, producer: KafkaProducer, limit: int = 100, replay: bool = False) -> int:
    predicate = "1=1" if replay else "published_at IS NULL"
    rows = conn.execute(f"SELECT event_id, topic, entity_id, payload_json FROM event_outbox WHERE {predicate} ORDER BY rowid LIMIT ?", (limit,)).fetchall()
    published = 0
    for row in rows:
        try:
            payload = json.loads(row["payload_json"])
            producer.send(row["topic"], key=row["entity_id"].encode(), value=json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")).get(timeout=15)
            if not replay:
                with transaction(conn):
                    conn.execute("UPDATE event_outbox SET published_at=?, attempts=attempts+1, last_error=NULL WHERE event_id=?", (datetime.now(timezone.utc).isoformat(timespec="milliseconds"), row["event_id"]))
            published += 1
        except Exception as exc:
            with transaction(conn):
                conn.execute("UPDATE event_outbox SET attempts=attempts+1, last_error=? WHERE event_id=?", (str(exc)[:500], row["event_id"]))
            raise
    producer.flush(timeout=15)
    return published


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish SQLite outbox events to Kafka with at-least-once semantics")
    parser.add_argument("--db", default=str(settings.db_path))
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--replay", action="store_true", help="Republish already published events without changing outbox state")
    args = parser.parse_args()
    conn = connect(args.db)
    initialize_schema(conn)
    producer = KafkaProducer(bootstrap_servers=settings.kafka_bootstrap_servers, client_id=settings.kafka_client_id, acks="all", retries=5, linger_ms=10)
    try:
        while True:
            count = publish_once(conn, producer, args.batch_size, replay=args.replay)
            if args.once or count == 0 or args.replay:
                print(f"Published {count} outbox events")
                break
            time.sleep(0.25)
    finally:
        producer.close()
        conn.close()


if __name__ == "__main__":
    main()
