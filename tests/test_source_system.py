from __future__ import annotations

import argparse
import sqlite3

from fraud.rules import evaluate_transaction
from source_simulator.continuous import Simulator
from source_simulator.database import connect, initialize_schema
from source_simulator.generate_historical import generate
from source_simulator.customer_names import customer_name


def test_schema_initializes(tmp_path):
    db = tmp_path / "banking.sqlite3"
    conn = connect(db)
    initialize_schema(conn)
    tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert {"customers", "accounts", "transactions", "event_outbox"}.issubset(tables)
    conn.close()


def test_customer_names_are_deterministic_and_human_readable():
    first = customer_name("CUS_0000001")
    assert first == customer_name("CUS_0000001")
    assert len(first.split()) == 2
    assert first.split()[1] in {"Sharma", "Verma", "Mehta", "Patel", "Iyer", "Nair", "Reddy", "Menon", "Kapoor", "Malhotra", "Bhatia", "Chopra", "Joshi", "Kulkarni", "Deshmukh", "Mishra", "Tiwari", "Agarwal", "Gupta", "Singh", "Khan", "Das", "Chatterjee", "Banerjee", "Rao", "Pillai", "Shah", "Saxena", "Sinha", "Ghosh", "Naidu"}


def test_small_historical_load_is_referentially_intact(tmp_path):
    db = tmp_path / "banking.sqlite3"
    args = argparse.Namespace(db=str(db), seed=7, customers=20, accounts=30, transactions=100, cards=10, loans=5, beneficiaries=25, branches=3)
    counts = generate(args)
    assert counts["transactions"] == 100
    conn = sqlite3.connect(db)
    assert conn.execute("SELECT COUNT(*) FROM customers").fetchone()[0] == 20
    assert conn.execute("SELECT COUNT(*) FROM accounts").fetchone()[0] == 30
    assert conn.execute("SELECT COUNT(*) FROM transactions WHERE account_id NOT IN (SELECT account_id FROM accounts)").fetchone()[0] == 0
    assert conn.execute("SELECT COUNT(*) FROM transactions WHERE customer_id NOT IN (SELECT customer_id FROM customers)").fetchone()[0] == 0
    conn.close()


def test_continuous_simulator_writes_outbox_and_demo(tmp_path):
    db = tmp_path / "banking.sqlite3"
    args = argparse.Namespace(db=str(db), seed=11, customers=4, accounts=4, transactions=3, cards=2, loans=1, beneficiaries=4, branches=1)
    generate(args)
    simulator = Simulator(str(db), seed=11)
    try:
        assert len(simulator.fraud_demo_once()) == 5
        assert simulator.run(events=2) == 2
    finally:
        simulator.conn.close()
    conn = sqlite3.connect(db)
    assert conn.execute("SELECT COUNT(*) FROM event_outbox").fetchone()[0] == 7
    conn.close()


def test_fraud_rules_are_explainable():
    tx = {"transaction_id": "T1", "customer_id": "C1", "account_id": "A1", "amount_paise": 1_250_000, "event_time": "2026-12-12T12:00:00+00:00", "new_beneficiary": True, "new_device": True, "location_unusual": True, "rapid_balance_depletion": True}
    alerts = evaluate_transaction(tx)
    assert {alert.detection_rule for alert in alerts} == {"UNUSUALLY_HIGH_AMOUNT", "NEW_BENEFICIARY_HIGH_VALUE", "UNUSUAL_TRANSACTION_LOCATION", "NEW_DEVICE_USAGE", "RAPID_BALANCE_DEPLETION"}
    assert {alert.severity for alert in alerts} == {"MEDIUM", "HIGH", "CRITICAL"}
