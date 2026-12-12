from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Iterable, Iterator, Sequence


SCHEMA_PATH = Path(__file__).resolve().parents[1] / "database" / "schema.sql"


def connect(db_path: Path | str) -> sqlite3.Connection:
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=60)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    return conn


def initialize_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA_PATH.read_text(encoding="utf-8"))
    conn.commit()


@contextmanager
def transaction(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise


def insert_many(conn: sqlite3.Connection, sql: str, rows: Iterable[Sequence[object]]) -> int:
    batch = list(rows)
    if not batch:
        return 0
    conn.executemany(sql, batch)
    return len(batch)


def insert_outbox(conn: sqlite3.Connection, event: dict) -> None:
    conn.execute(
        """INSERT OR IGNORE INTO event_outbox
           (event_id, topic, entity_type, entity_id, payload_json, event_time)
           VALUES (?, ?, ?, ?, ?, ?)""",
        (
            event["event_id"],
            event["topic"],
            event["entity_type"],
            event["entity_id"],
            json.dumps(event, separators=(",", ":"), sort_keys=True),
            event["event_time"],
        ),
    )
