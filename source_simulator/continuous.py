from __future__ import annotations

import argparse
import random
import signal
import time
from datetime import datetime, timezone

from .config import settings
from .customer_names import customer_name
from .database import connect, initialize_schema, insert_outbox, transaction
from .events import make_event, utc_now


CHANNELS = ("UPI", "NEFT", "RTGS", "IMPS", "ATM", "CARD")
LOCATIONS = ("Mumbai", "Pune", "Bengaluru", "Chennai", "Hyderabad", "Delhi", "Jaipur", "Kolkata")


class Simulator:
    def __init__(self, db_path: str, seed: int = 20261212):
        self.conn = connect(db_path)
        initialize_schema(self.conn)
        self.rng = random.Random(seed)
        self.running = True
        self.accounts = [dict(row) for row in self.conn.execute("SELECT account_id, customer_id, balance_paise FROM accounts WHERE status='ACTIVE'")]
        for account in self.accounts:
            account["customer_name"] = customer_name(account["customer_id"])
        self.beneficiaries = [row[0] for row in self.conn.execute("SELECT beneficiary_id FROM beneficiaries WHERE status='ACTIVE'")]
        if not self.accounts:
            raise RuntimeError("No active accounts found. Run generate_historical.py first.")

    def stop(self, *_args) -> None:
        self.running = False

    def _transaction(self, *, amount: int | None = None, status: str | None = None, account: dict | None = None, flags: dict | None = None) -> dict:
        account = account or self.rng.choice(self.accounts)
        direction = "DEBIT" if self.rng.random() < 0.68 else "CREDIT"
        amount = amount or self.rng.randint(100, 250_000)
        resolved_status = status or ("SUCCESS" if self.rng.random() < 0.97 else "FAILED")
        if resolved_status == "SUCCESS" and direction == "DEBIT" and account["balance_paise"] < amount:
            direction = "CREDIT"
        if resolved_status == "SUCCESS":
            account["balance_paise"] += amount if direction == "CREDIT" else -amount
        tx_id = f"LIVE_{int(time.time() * 1000)}_{self.rng.randint(1000, 9999)}"
        channel = self.rng.choice(CHANNELS)
        payload = {
            "transaction_id": tx_id,
            "account_id": account["account_id"],
            "customer_id": account["customer_id"],
            "customer_name": account["customer_name"],
            "beneficiary_id": self.rng.choice(self.beneficiaries) if self.beneficiaries and channel in ("UPI", "NEFT", "IMPS") else None,
            "transaction_type": "TRANSFER" if channel in ("UPI", "NEFT", "RTGS", "IMPS") else channel,
            "channel": channel,
            "direction": direction,
            "amount_paise": amount,
            "currency": "INR",
            "status": resolved_status,
            "location": self.rng.choice(LOCATIONS),
            "device_id": f"LIVEDEV_{self.rng.randint(1, 5000):05d}",
            "event_time": utc_now(),
            **(flags or {}),
        }
        event = make_event("bank-transactions", "transaction", tx_id, payload, payload["event_time"])
        with transaction(self.conn):
            self.conn.execute("""INSERT INTO transactions
                (transaction_id, account_id, customer_id, beneficiary_id, transaction_type, channel, direction,
                 amount_paise, currency, status, location, device_id, event_time, created_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""", (tx_id, payload["account_id"], payload["customer_id"], payload["beneficiary_id"], payload["transaction_type"], payload["channel"], payload["direction"], amount, "INR", payload["status"], payload["location"], payload["device_id"], payload["event_time"], payload["event_time"]))
            self.conn.execute("UPDATE accounts SET balance_paise=?, updated_at=? WHERE account_id=?", (account["balance_paise"], utc_now(), account["account_id"]))
            insert_outbox(self.conn, event)
        return event

    def fraud_demo_once(self) -> list[dict]:
        account = self.accounts[0]
        events = []
        for _ in range(4):
            events.append(self._transaction(amount=1_000, status="FAILED", account=account, flags={"new_device": True}))
        events.append(self._transaction(amount=1_250_000, status="SUCCESS", account=account, flags={"new_beneficiary": True, "new_device": True, "location_unusual": True, "rapid_balance_depletion": True}))
        return events

    def run(self, events: int | None = None, fraud_demo_once: bool = False) -> int:
        if fraud_demo_once:
            demo = self.fraud_demo_once()
            print(f"Generated controlled fraud demonstration events: {len(demo)}")
        interval = settings.simulated_day_seconds / max(settings.events_per_simulated_day, 1)
        generated = 0
        while self.running and (events is None or generated < events):
            self._transaction()
            generated += 1
            if generated % 100 == 0:
                print(f"Generated {generated} live events")
            time.sleep(max(0.01, interval))
        return generated


def main() -> None:
    parser = argparse.ArgumentParser(description="Continuously generate synthetic banking events into SQLite and the outbox")
    parser.add_argument("--db", default=str(settings.db_path))
    parser.add_argument("--events", type=int, default=None, help="Generate a finite number; omit to run until Ctrl+C")
    parser.add_argument("--seed", type=int, default=20261212)
    parser.add_argument("--fraud-demo-once", action="store_true")
    args = parser.parse_args()
    simulator = Simulator(args.db, args.seed)
    signal.signal(signal.SIGINT, simulator.stop)
    signal.signal(signal.SIGTERM, simulator.stop)
    try:
        generated = simulator.run(args.events, args.fraud_demo_once)
        print(f"Simulator stopped after {generated} generated events")
    finally:
        simulator.conn.close()


if __name__ == "__main__":
    main()
