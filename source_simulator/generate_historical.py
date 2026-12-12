from __future__ import annotations

import argparse
import random
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone
from typing import Iterable

from faker import Faker

from .config import settings
from .database import connect, initialize_schema


BRANCHES = [
    ("Mumbai", "Maharashtra", "WEST"), ("Pune", "Maharashtra", "WEST"),
    ("Bengaluru", "Karnataka", "SOUTH"), ("Chennai", "Tamil Nadu", "SOUTH"),
    ("Hyderabad", "Telangana", "SOUTH"), ("Delhi", "Delhi", "NORTH"),
    ("Jaipur", "Rajasthan", "NORTH"), ("Kolkata", "West Bengal", "EAST"),
    ("Bhubaneswar", "Odisha", "EAST"), ("Ahmedabad", "Gujarat", "WEST"),
]
ACCOUNT_TYPES = ("SAVINGS", "CURRENT", "SALARY")
CHANNELS = ("UPI", "NEFT", "RTGS", "IMPS", "ATM", "CARD")
LOCATIONS = ("Mumbai", "Pune", "Bengaluru", "Chennai", "Hyderabad", "Delhi", "Jaipur", "Kolkata")


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="seconds")


def uid(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:16]}"


def batches(items: Iterable[tuple], size: int = 5000):
    batch: list[tuple] = []
    for item in items:
        batch.append(item)
        if len(batch) == size:
            yield batch
            batch = []
    if batch:
        yield batch


def generate(args: argparse.Namespace) -> dict[str, int]:
    rng = random.Random(args.seed)
    fake = Faker("en_IN")
    Faker.seed(args.seed)
    conn = connect(args.db)
    initialize_schema(conn)
    now = datetime.now(timezone.utc)
    counts: dict[str, int] = {}

    branch_rows: list[tuple] = []
    branch_ids: list[str] = []
    for i in range(args.branches):
        city, state, region = BRANCHES[i % len(BRANCHES)]
        branch_id = f"BR_{i + 1:04d}"
        branch_ids.append(branch_id)
        branch_rows.append((branch_id, f"{region[:2]}{i + 1:03d}", f"{city} Central Branch {i + 1}", city, state, region))
    conn.executemany("INSERT OR IGNORE INTO branches VALUES (?,?,?,?,?,?)", branch_rows)
    counts["branches"] = len(branch_rows)

    customer_rows: list[tuple] = []
    customer_ids: list[str] = []
    for i in range(args.customers):
        customer_id = f"CUS_{i + 1:07d}"
        customer_ids.append(customer_id)
        created = now - timedelta(days=rng.randint(10, 2500))
        customer_rows.append((customer_id, f"{fake.first_name()} {fake.last_name()}", f"{customer_id.lower()}@synthetic.example", f"+91{rng.randint(6000000000, 9999999999)}", (now - timedelta(days=rng.randint(18 * 365, 70 * 365))).date().isoformat(), rng.choices(["LOW", "MEDIUM", "HIGH"], weights=[75, 20, 5])[0], iso(created), iso(now)))
        if len(customer_rows) >= 5000:
            conn.executemany("INSERT OR IGNORE INTO customers VALUES (?,?,?,?,?,?,?,?)", customer_rows)
            customer_rows.clear()
    if customer_rows:
        conn.executemany("INSERT OR IGNORE INTO customers VALUES (?,?,?,?,?,?,?,?)", customer_rows)
    counts["customers"] = len(customer_ids)

    account_rows: list[tuple] = []
    account_ids: list[str] = []
    account_customers: dict[str, str] = {}
    balances: dict[str, int] = {}
    for i in range(args.accounts):
        account_id = f"ACC_{i + 1:07d}"
        customer_id = customer_ids[i % len(customer_ids)]
        account_ids.append(account_id)
        account_customers[account_id] = customer_id
        opened = now - timedelta(days=rng.randint(10, 2200))
        balance = rng.randint(10_000, 2_000_000)
        balances[account_id] = balance
        account_rows.append((account_id, customer_id, rng.choice(branch_ids), rng.choice(ACCOUNT_TYPES), rng.choices(["ACTIVE", "INACTIVE"], weights=[95, 5])[0], "INR", balance, iso(opened), iso(now)))
        if len(account_rows) >= 5000:
            conn.executemany("INSERT OR IGNORE INTO accounts VALUES (?,?,?,?,?,?,?,?,?)", account_rows)
            account_rows.clear()
    if account_rows:
        conn.executemany("INSERT OR IGNORE INTO accounts VALUES (?,?,?,?,?,?,?,?,?)", account_rows)
    counts["accounts"] = len(account_ids)

    kyc_rows = []
    for customer_id in customer_ids:
        kyc_rows.append((uid("KYC"), customer_id, rng.choices(["VERIFIED", "PENDING", "REVIEW"], weights=[92, 6, 2])[0], rng.choice(["FULL", "MINIMUM", "ENHANCED"]), iso(now - timedelta(days=rng.randint(1, 1800)))))
        if len(kyc_rows) >= 5000:
            conn.executemany("INSERT OR IGNORE INTO kyc_records VALUES (?,?,?,?,?)", kyc_rows)
            kyc_rows.clear()
    if kyc_rows:
        conn.executemany("INSERT OR IGNORE INTO kyc_records VALUES (?,?,?,?,?)", kyc_rows)
    counts["kyc_records"] = len(customer_ids)

    beneficiary_ids: list[str] = []
    beneficiary_rows = []
    for i in range(args.beneficiaries):
        beneficiary_id = f"BEN_{i + 1:07d}"
        account_id = rng.choice(account_ids)
        beneficiary_ids.append(beneficiary_id)
        beneficiary_rows.append((beneficiary_id, account_customers[account_id], account_id, f"Payee {i + 1:07d}", f"SYNTHBANK{rng.randint(100,999)}", iso(now - timedelta(days=rng.randint(1, 1800))), "ACTIVE"))
        if len(beneficiary_rows) >= 5000:
            conn.executemany("INSERT OR IGNORE INTO beneficiaries VALUES (?,?,?,?,?,?,?)", beneficiary_rows)
            beneficiary_rows.clear()
    if beneficiary_rows:
        conn.executemany("INSERT OR IGNORE INTO beneficiaries VALUES (?,?,?,?,?,?,?)", beneficiary_rows)
    counts["beneficiaries"] = len(beneficiary_ids)

    card_rows = []
    for i in range(args.cards):
        account_id = rng.choice(account_ids)
        card_rows.append((f"CARD_{i + 1:07d}", account_customers[account_id], account_id, rng.choice(["DEBIT", "CREDIT"]), "ACTIVE", iso(now - timedelta(days=rng.randint(1, 1500))), f"{rng.randint(0, 9999):04d}"))
        if len(card_rows) >= 5000:
            conn.executemany("INSERT OR IGNORE INTO cards VALUES (?,?,?,?,?,?,?)", card_rows)
            card_rows.clear()
    if card_rows:
        conn.executemany("INSERT OR IGNORE INTO cards VALUES (?,?,?,?,?,?,?)", card_rows)
    counts["cards"] = args.cards

    loan_rows = []
    for i in range(args.loans):
        account_id = rng.choice(account_ids)
        principal = rng.randint(100_000, 5_000_000)
        outstanding = rng.randint(0, principal)
        loan_rows.append((f"LOAN_{i + 1:07d}", account_customers[account_id], account_id, rng.choice(["HOME", "PERSONAL", "AUTO", "EDUCATION"]), principal, outstanding, rng.randint(700, 1800), "ACTIVE" if outstanding else "CLOSED", iso(now - timedelta(days=rng.randint(1, 1800)))))
    conn.executemany("INSERT OR IGNORE INTO loans VALUES (?,?,?,?,?,?,?,?,?)", loan_rows)
    counts["loans"] = len(loan_rows)

    tx_count = 0
    tx_rows: list[tuple] = []
    touched_accounts: set[str] = set()
    for i in range(args.transactions):
        account_id = rng.choice(account_ids)
        customer_id = account_customers[account_id]
        channel = rng.choice(CHANNELS)
        direction = "CREDIT" if rng.random() < 0.32 else "DEBIT"
        amount = rng.randint(100, 250_000 if channel not in ("RTGS", "NEFT") else 1_500_000)
        status = "SUCCESS" if rng.random() < 0.96 else "FAILED"
        if status == "SUCCESS" and direction == "DEBIT" and balances[account_id] < amount:
            direction = "CREDIT"
        if status == "SUCCESS":
            balances[account_id] += amount if direction == "CREDIT" else -amount
            touched_accounts.add(account_id)
        event_time = now - timedelta(days=rng.randint(0, 365), seconds=rng.randint(0, 86_399))
        tx_rows.append((f"TXN_{i + 1:08d}", account_id, customer_id, rng.choice(beneficiary_ids) if beneficiary_ids and channel in ("UPI", "IMPS", "NEFT") and rng.random() < 0.35 else None, "TRANSFER" if channel in ("UPI", "NEFT", "RTGS", "IMPS") else channel, channel, direction, amount, "INR", status, rng.choice(LOCATIONS), f"DEV_{rng.randint(1, max(100, args.customers // 2)):06d}", iso(event_time), iso(now)))
        tx_count += 1
        if len(tx_rows) >= 5000:
            conn.executemany("INSERT OR IGNORE INTO transactions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)", tx_rows)
            conn.executemany("UPDATE accounts SET balance_paise = ?, updated_at = ? WHERE account_id = ?", [(balances[a], iso(now), a) for a in touched_accounts])
            conn.commit()
            tx_rows.clear()
            touched_accounts.clear()
    if tx_rows:
        conn.executemany("INSERT OR IGNORE INTO transactions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)", tx_rows)
        conn.executemany("UPDATE accounts SET balance_paise = ?, updated_at = ? WHERE account_id = ?", [(balances[a], iso(now), a) for a in touched_accounts])
        conn.commit()
    counts["transactions"] = tx_count
    conn.close()
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate referentially intact synthetic banking history in batches")
    parser.add_argument("--db", default=str(settings.db_path))
    parser.add_argument("--seed", type=int, default=20261212)
    parser.add_argument("--customers", type=int, default=50_000)
    parser.add_argument("--accounts", type=int, default=65_000)
    parser.add_argument("--transactions", type=int, default=500_000)
    parser.add_argument("--cards", type=int, default=30_000)
    parser.add_argument("--loans", type=int, default=10_000)
    parser.add_argument("--beneficiaries", type=int, default=80_000)
    parser.add_argument("--branches", type=int, default=100)
    args = parser.parse_args()
    print(generate(args))


if __name__ == "__main__":
    main()
