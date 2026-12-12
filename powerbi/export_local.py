from __future__ import annotations

import argparse
import csv
import sqlite3
from pathlib import Path


EXPORTS = {
    "fact_transactions": "SELECT * FROM transactions",
    "dim_customer": "SELECT * FROM customers",
    "dim_account": "SELECT * FROM accounts",
    "dim_branch": "SELECT * FROM branches",
    "fact_loans": "SELECT * FROM loans",
    "fact_fraud_alerts": "SELECT * FROM fraud_alerts",
}


def export(db_path: str, output_root: Path) -> dict[str, int]:
    conn = sqlite3.connect(db_path)
    output_root.mkdir(parents=True, exist_ok=True)
    counts = {}
    for name, query in EXPORTS.items():
        cursor = conn.execute(query)
        path = output_root / f"{name}.csv"
        with path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow([description[0] for description in cursor.description])
            rows = cursor.fetchall()
            writer.writerows(rows)
        counts[name] = len(rows)
    conn.close()
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Export local Gold-compatible extracts for Power BI smoke testing")
    parser.add_argument("--db", default="data/banking.sqlite3")
    parser.add_argument("--output", default="data/exports")
    args = parser.parse_args()
    print(export(args.db, Path(args.output)))


if __name__ == "__main__":
    main()
