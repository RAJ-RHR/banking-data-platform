from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")


def _int(name: str, default: int) -> int:
    value = os.getenv(name)
    return int(value) if value not in (None, "") else default


def _float(name: str, default: float) -> float:
    value = os.getenv(name)
    return float(value) if value not in (None, "") else default


@dataclass(frozen=True)
class Settings:
    db_path: Path = Path(os.getenv("BANKING_DB_PATH", "data/banking.sqlite3"))
    landing_root: Path = Path(os.getenv("LANDING_ROOT", "data/landing"))
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
    kafka_client_id: str = os.getenv("KAFKA_CLIENT_ID", "banking-platform")
    kafka_group_id: str = os.getenv("KAFKA_GROUP_ID", "banking-platform-landing")
    simulated_day_seconds: int = _int("SIMULATED_DAY_SECONDS", 60)
    events_per_simulated_day: int = _int("EVENTS_PER_SIMULATED_DAY", 700)
    duplicate_rate: float = _float("EVENT_DUPLICATE_RATE", 0.02)
    fraud_alert_min_score: int = _int("FRAUD_ALERT_MIN_SCORE", 70)

    def resolve(self) -> "Settings":
        return Settings(
            db_path=(PROJECT_ROOT / self.db_path).resolve() if not self.db_path.is_absolute() else self.db_path,
            landing_root=(PROJECT_ROOT / self.landing_root).resolve() if not self.landing_root.is_absolute() else self.landing_root,
            kafka_bootstrap_servers=self.kafka_bootstrap_servers,
            kafka_client_id=self.kafka_client_id,
            kafka_group_id=self.kafka_group_id,
            simulated_day_seconds=self.simulated_day_seconds,
            events_per_simulated_day=self.events_per_simulated_day,
            duplicate_rate=self.duplicate_rate,
            fraud_alert_min_score=self.fraud_alert_min_score,
        )


settings = Settings().resolve()
