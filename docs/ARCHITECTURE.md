# Architecture

```text
SQLite operational source
        |
Python event simulator + Kafka producer
        |
Kafka KRaft on 127.0.0.1:9092
        |
Checkpointed consumer / landing bridge
        |
NDJSON files partitioned by topic and UTC date
        |
Databricks Bronze -> Silver -> Gold Delta tables
        |
Fraud rules, alert history, reconciliation
        |
Databricks SQL / Power BI / SMTP-safe notification queue
```

The file bridge is the cloud boundary. Databricks Free Edition cannot be assumed to route to a developer laptop's localhost Kafka listener, so the bridge is incremental, replayable, and compatible with a user-selected supported landing destination. It records topic, partition, offset, event ID, batch ID, event time, ingestion time, and original JSON payload.

The source simulator owns business-state changes in SQLite. Every event has a stable event ID, correlation ID, schema version, source timestamp, and ingestion timestamp. Consumers deduplicate on event ID; failed records are routed to a dead-letter path with the original payload and exception metadata.
