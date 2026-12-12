from __future__ import annotations

import argparse

from .config import settings
from .database import connect, initialize_schema


def main() -> None:
    parser = argparse.ArgumentParser(description="Create the banking SQLite operational schema")
    parser.add_argument("--db", default=str(settings.db_path))
    args = parser.parse_args()
    conn = connect(args.db)
    initialize_schema(conn)
    conn.close()
    print(f"Initialized SQLite banking schema at {args.db}")


if __name__ == "__main__":
    main()
