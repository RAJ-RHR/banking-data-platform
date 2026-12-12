# Local Kafka/KRaft

Kafka is configured as one combined broker/controller node on `127.0.0.1` only. The project uses direct Java entry points because the Kafka 4.4 Windows batch wrapper can exceed Windows command-line length limits on this distribution.

```powershell
.\scripts\start_kafka.ps1
.\.venv\Scripts\python.exe kafka\create_topics.py
.\scripts\stop_kafka.ps1
```

The broker data directory is `data/kafka-logs/` and is ignored by Git. It is safe to stop and restart the broker using the scripts; the metadata directory is formatted only on first start.
