# Troubleshooting

## Java is not found

Use the project-local runtime under `.tools\java\bin\java.exe`. The original system `java` entry was a broken Oracle `javapath` link; the project scripts do not modify it.

## Kafka does not bind

Check `logs/kafka.stderr.log` and ports 9092/9093. Start only with `scripts/start_kafka.ps1`; it binds to `127.0.0.1` and does not expose Kafka publicly. If the broker was interrupted during first format, verify `data/kafka-logs/meta.properties` and rerun the start script.

## Producer cannot publish

Confirm Kafka is listening and run `kafka/create_topics.py`. The publisher leaves failed outbox rows unpublished and records `attempts` and `last_error` so the next run retries them.

## Databricks cannot read the landing path

The laptop's `127.0.0.1` is not a Databricks endpoint. Upload/sync the NDJSON files to a supported Free Edition Volume or landing location, then use the Bronze notebook's `landing_path` widget. Select `text` if Auto Loader is not exposed in the workspace.

## Emails are not sent

This is expected until `SMTP_HOST`, `SMTP_PORT`, `SMTP_USERNAME`, `SMTP_PASSWORD`, `SMTP_FROM`, and `SMTP_TO` are configured in `.env`. Without SMTP settings, High/Critical alerts are written to the notification queue and the notification history records `QUEUED`.
