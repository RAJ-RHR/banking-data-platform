from __future__ import annotations

import argparse
import json
from pathlib import Path

from source_simulator.database import connect, initialize_schema


def reconcile(db_path: str, landing_root: Path) -> dict:
    conn = connect(db_path)
    initialize_schema(conn)
    counts = {
        "source_transactions": conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0],
        "outbox_events": conn.execute("SELECT COUNT(*) FROM event_outbox").fetchone()[0],
        "unpublished_outbox_events": conn.execute("SELECT COUNT(*) FROM event_outbox WHERE published_at IS NULL").fetchone()[0],
    }
    landing_files = list(landing_root.rglob("*.ndjson")) if landing_root.exists() else []
    counts["landing_files"] = len(landing_files)
    counts["landing_events"] = sum(sum(1 for _ in path.open("r", encoding="utf-8")) for path in landing_files)
    counts["status"] = "PASS" if counts["unpublished_outbox_events"] == 0 else "PENDING"
    conn.close()
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Produce a local source/landing reconciliation report")
    parser.add_argument("--db", default="data/banking.sqlite3")
    parser.add_argument("--landing-root", default="data/landing")
    parser.add_argument("--output", default="data/reconciliation.json")
    args = parser.parse_args()
    report = reconcile(args.db, Path(args.landing_root))
    Path(args.output).parent.mkdir(parents=True, exist_ok=True)
    Path(args.output).write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
