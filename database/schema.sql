PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS customers (
    customer_id TEXT PRIMARY KEY,
    full_name TEXT NOT NULL,
    email TEXT NOT NULL,
    phone TEXT NOT NULL,
    date_of_birth TEXT NOT NULL,
    risk_category TEXT NOT NULL DEFAULT 'LOW',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS branches (
    branch_id TEXT PRIMARY KEY,
    branch_code TEXT NOT NULL UNIQUE,
    branch_name TEXT NOT NULL,
    city TEXT NOT NULL,
    state TEXT NOT NULL,
    region TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS accounts (
    account_id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL REFERENCES customers(customer_id),
    branch_id TEXT NOT NULL REFERENCES branches(branch_id),
    account_type TEXT NOT NULL,
    status TEXT NOT NULL,
    currency TEXT NOT NULL DEFAULT 'INR',
    balance_paise INTEGER NOT NULL DEFAULT 0,
    opened_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS beneficiaries (
    beneficiary_id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL REFERENCES customers(customer_id),
    account_id TEXT NOT NULL REFERENCES accounts(account_id),
    beneficiary_name TEXT NOT NULL,
    destination_bank TEXT NOT NULL,
    added_at TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'ACTIVE'
);

CREATE TABLE IF NOT EXISTS cards (
    card_id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL REFERENCES customers(customer_id),
    account_id TEXT NOT NULL REFERENCES accounts(account_id),
    card_type TEXT NOT NULL,
    status TEXT NOT NULL,
    issued_at TEXT NOT NULL,
    last_four TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS kyc_records (
    kyc_id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL REFERENCES customers(customer_id),
    kyc_status TEXT NOT NULL,
    verification_level TEXT NOT NULL,
    verified_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS loans (
    loan_id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL REFERENCES customers(customer_id),
    account_id TEXT NOT NULL REFERENCES accounts(account_id),
    loan_type TEXT NOT NULL,
    principal_paise INTEGER NOT NULL,
    outstanding_paise INTEGER NOT NULL,
    interest_rate_bps INTEGER NOT NULL,
    status TEXT NOT NULL,
    originated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS transactions (
    transaction_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL REFERENCES accounts(account_id),
    customer_id TEXT NOT NULL REFERENCES customers(customer_id),
    beneficiary_id TEXT REFERENCES beneficiaries(beneficiary_id),
    transaction_type TEXT NOT NULL,
    channel TEXT NOT NULL,
    direction TEXT NOT NULL,
    amount_paise INTEGER NOT NULL CHECK (amount_paise > 0),
    currency TEXT NOT NULL DEFAULT 'INR',
    status TEXT NOT NULL,
    location TEXT NOT NULL,
    device_id TEXT NOT NULL,
    event_time TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS event_outbox (
    event_id TEXT PRIMARY KEY,
    topic TEXT NOT NULL,
    entity_type TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    event_time TEXT NOT NULL,
    published_at TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT
);

CREATE TABLE IF NOT EXISTS fraud_alerts (
    alert_id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL,
    transaction_id TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    account_id TEXT NOT NULL,
    amount_paise INTEGER NOT NULL,
    detection_rule TEXT NOT NULL,
    risk_score INTEGER NOT NULL,
    severity TEXT NOT NULL,
    detection_timestamp TEXT NOT NULL,
    alert_status TEXT NOT NULL DEFAULT 'PENDING',
    investigation_notes TEXT,
    reason TEXT NOT NULL,
    UNIQUE(event_id, detection_rule)
);

CREATE TABLE IF NOT EXISTS notification_history (
    alert_id TEXT PRIMARY KEY REFERENCES fraud_alerts(alert_id),
    delivery_status TEXT NOT NULL,
    attempted_at TEXT NOT NULL,
    error_message TEXT
);

CREATE TABLE IF NOT EXISTS data_quality_runs (
    run_id TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL,
    source_record_count INTEGER NOT NULL,
    bronze_record_count INTEGER NOT NULL,
    silver_valid_count INTEGER NOT NULL,
    silver_rejected_count INTEGER NOT NULL,
    gold_record_count INTEGER NOT NULL,
    duplicate_count INTEGER NOT NULL,
    failed_processing_count INTEGER NOT NULL,
    processing_duration_ms INTEGER NOT NULL,
    reconciliation_status TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_transactions_account_event_time ON transactions(account_id, event_time);
CREATE INDEX IF NOT EXISTS idx_transactions_customer_event_time ON transactions(customer_id, event_time);
CREATE INDEX IF NOT EXISTS idx_outbox_unpublished ON event_outbox(published_at, topic);
