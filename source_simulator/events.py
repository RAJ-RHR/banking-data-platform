from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def make_event(topic: str, entity_type: str, entity_id: str, payload: dict[str, Any], event_time: str | None = None) -> dict[str, Any]:
    return {
        "event_id": str(uuid.uuid4()),
        "correlation_id": str(uuid.uuid4()),
        "schema_version": 1,
        "topic": topic,
        "entity_type": entity_type,
        "entity_id": entity_id,
        "event_time": event_time or utc_now(),
        "ingestion_time": utc_now(),
        "payload": payload,
    }
