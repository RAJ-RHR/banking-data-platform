from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

# Keep the repository's administration scripts under kafka/ without shadowing
# the third-party kafka-python package when this file is run directly.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from kafka import KafkaAdminClient
from kafka.admin import NewTopic

from source_simulator.config import settings


def main() -> None:
    parser = argparse.ArgumentParser(description="Create banking Kafka topics")
    parser.add_argument("--bootstrap", default=settings.kafka_bootstrap_servers)
    parser.add_argument("--config", default=str(Path(__file__).resolve().parents[1] / "config" / "topics.json"))
    args = parser.parse_args()
    spec = json.loads(Path(args.config).read_text(encoding="utf-8"))
    admin = KafkaAdminClient(bootstrap_servers=args.bootstrap, client_id="banking-topic-admin")
    try:
        topics = [NewTopic(t["name"], num_partitions=t["partitions"], replication_factor=1) for t in spec["topics"]]
        created = admin.create_topics(topics, validate_only=False)
        print(f"Created topics: {created}")
    except Exception as exc:
        if "TopicExists" in type(exc).__name__ or "already exists" in str(exc).lower():
            print("Topics already exist; no changes required")
        else:
            raise
    finally:
        admin.close()


if __name__ == "__main__":
    main()
