"""Refresh existing synthetic SQLite customer names in place."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from source_simulator.customer_names import customer_name
from source_simulator.database import connect, initialize_schema


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default="data/banking.sqlite3")
    args = parser.parse_args()
    conn = connect(args.db)
    initialize_schema(conn)
    rows = conn.execute("SELECT customer_id FROM customers").fetchall()
    conn.executemany(
        "UPDATE customers SET full_name = ?, email = ? WHERE customer_id = ?",
        [(customer_name(row[0]), f"{row[0].lower()}@synthetic.example", row[0]) for row in rows],
    )
    conn.commit()
    print(f"Refreshed {len(rows)} synthetic customer names in {args.db}")
    conn.close()


if __name__ == "__main__":
    main()
