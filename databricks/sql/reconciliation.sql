SELECT 'bronze_events' AS layer, COUNT(*) AS record_count FROM banking_bronze.bronze_events
UNION ALL SELECT 'silver_transactions', COUNT(*) FROM banking_silver.fact_transactions
UNION ALL SELECT 'silver_quarantine', COUNT(*) FROM banking_silver.quarantine_events
UNION ALL SELECT 'gold_transactions', COUNT(*) FROM banking_gold.fact_transactions
UNION ALL SELECT 'gold_fraud_alerts', COUNT(*) FROM banking_gold.fact_fraud_alerts;
