# Setup

## Local-only setup

From the repository root in PowerShell:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\pip.exe install -r requirements.txt
Copy-Item .env.example .env
```

The first implementation stages keep all runtime data under `data/` and all logs under `logs/`. Do not place credentials in source files.

## Kafka/KRaft

Java 17 and Apache Kafka are intentionally kept as portable project-local tools under `.tools/`. The Kafka broker binds to `127.0.0.1:9092`; it is not intended to be reachable from the public internet. The broker configuration uses a small heap and short local retention suitable for an 8 GB machine.

## Databricks Free Edition

The local bridge writes newline-delimited JSON files partitioned by topic and UTC date. Databricks reads these files incrementally using Auto Loader when available, or a checkpointed file stream fallback. A Databricks sign-in and workspace-specific storage choice are required before deploying notebooks; the repository does not guess or store those credentials.

## Power BI

Power BI Desktop is optional for the local build. The Gold export contract is documented and can be consumed using the supported Databricks connector after the user verifies that the connector is enabled in their Free Edition workspace. If direct connectivity is unavailable, the automated export produces refreshable CSV/Parquet files without pretending the connector works.
