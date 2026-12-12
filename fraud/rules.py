from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Iterable


@dataclass(frozen=True)
class FraudAlert:
    transaction_id: str
    customer_id: str
    account_id: str
    detection_rule: str
    risk_score: int
    severity: str
    detection_timestamp: str
    reason: str


def _severity(score: int) -> str:
    if score >= 90:
        return "CRITICAL"
    if score >= 70:
        return "HIGH"
    if score >= 40:
        return "MEDIUM"
    return "LOW"


def evaluate_transaction(tx: dict[str, Any], recent: Iterable[dict[str, Any]] = ()) -> list[FraudAlert]:
    alerts: list[FraudAlert] = []
    event_time = datetime.fromisoformat(tx["event_time"].replace("Z", "+00:00"))
    recent_rows = list(recent)
    rules: list[tuple[str, int, str]] = []
    amount = int(tx.get("amount_paise", 0))
    if amount >= 1_000_000:
        rules.append(("UNUSUALLY_HIGH_AMOUNT", 75, "Transaction amount exceeds the high-value synthetic threshold"))
    last_10m = []
    for row in recent_rows:
        other_time = datetime.fromisoformat(row["event_time"].replace("Z", "+00:00"))
        if event_time - timedelta(minutes=10) <= other_time <= event_time and row.get("account_id") == tx.get("account_id"):
            last_10m.append(row)
    if len(last_10m) >= 4:
        rules.append(("RAPID_TRANSACTION_BURST", 78, "At least four account transactions occurred within ten minutes"))
    failed = [r for r in recent_rows if r.get("account_id") == tx.get("account_id") and r.get("status") == "FAILED" and event_time - timedelta(minutes=30) <= datetime.fromisoformat(r["event_time"].replace("Z", "+00:00")) <= event_time]
    if tx.get("status") == "FAILED" and len(failed) >= 3:
        rules.append(("MULTIPLE_FAILED_TRANSACTIONS", 72, "Repeated failed attempts were observed for the account"))
    if tx.get("new_beneficiary") and amount >= 500_000:
        rules.append(("NEW_BENEFICIARY_HIGH_VALUE", 88, "A high-value transfer followed creation of a new beneficiary"))
    if tx.get("location_unusual"):
        rules.append(("UNUSUAL_TRANSACTION_LOCATION", 70, "Transaction location differs from the synthetic customer profile"))
    if tx.get("new_device"):
        rules.append(("NEW_DEVICE_USAGE", 65, "Transaction uses a device not previously seen for the account"))
    if tx.get("rapid_balance_depletion"):
        rules.append(("RAPID_BALANCE_DEPLETION", 92, "Multiple debits rapidly depleted the synthetic account balance"))
    for rule, score, reason in rules:
        alerts.append(FraudAlert(tx["transaction_id"], tx["customer_id"], tx["account_id"], rule, score, _severity(score), tx["event_time"], reason))
    return alerts
