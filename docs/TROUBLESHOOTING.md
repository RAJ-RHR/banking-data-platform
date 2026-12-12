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

The Databricks dashboard subscription is the primary email path. Confirm that the `dashboard_refresh` task has `rajhansraj2000@gmail.com` selected as a subscriber and that the job trigger is `10:00 AM (UTC+05:30 — Asia/Kolkata)`. The email is sent after the dashboard task succeeds; it is not sent when an upstream task fails.

The optional `05_email_report` notebook is a custom SMTP path. It requires the documented Databricks secret scope `banking-platform-email` with `smtp_host`, `smtp_port`, `smtp_username`, `smtp_password`, and `smtp_from`. The notebook deliberately stops with a clear error when those secrets are missing; no password is stored in this repository.

For the local path, without `SMTP_HOST`, `SMTP_PORT`, `SMTP_USERNAME`, `SMTP_PASSWORD`, `SMTP_FROM`, and `SMTP_TO` in `.env`, High/Critical alerts are written to the notification queue and notification history records `QUEUED`.
