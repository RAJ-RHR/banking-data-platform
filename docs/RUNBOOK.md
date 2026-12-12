# Runbook

From `banking-data-platform/`:

```powershell
.\.venv\Scripts\python.exe -m source_simulator.init_database
.\.venv\Scripts\python.exe -m source_simulator.generate_historical
.\scripts\start_kafka.ps1
.\.venv\Scripts\python.exe kafka\create_topics.py
```

Run the source and publisher in separate terminals:

```powershell
.\.venv\Scripts\python.exe -m source_simulator.continuous --fraud-demo-once
.\.venv\Scripts\python.exe -m producers.outbox_publisher
```

Run the landing bridge in a third terminal:

```powershell
.\.venv\Scripts\python.exe -m ingestion_bridge.landing_bridge
```

Then execute fraud rules and reconciliation:

```powershell
.\.venv\Scripts\python.exe -m fraud.detect
.\.venv\Scripts\python.exe -m monitoring.reconciliation
```

The simulator handles Ctrl+C and the publisher/bridge are at-least-once components. Event IDs, outbox uniqueness, committed Kafka offsets, and alert uniqueness make restarts and replay safe.

To exercise replay handling, republish a bounded batch with `--replay` and consume it with the same bridge group. The bridge's event-ID ledger skips the duplicate landing, and the fraud detector's `(event_id, detection_rule)` uniqueness skips duplicate alerts.
