# Power BI integration contract

Power BI Desktop was not installed during the environment audit, so no `.pbix` file is being presented as completed. The model contract and refreshable fallback are included here.

## Preferred connection

After the Databricks Gold tables are available, use the Databricks connector exposed by the user's Free Edition workspace and connect to:

- `banking_gold.fact_transactions`
- `banking_gold.fact_fraud_alerts`
- `banking_gold.daily_transaction_summary`
- `banking_gold.customer_risk_summary`
- `banking_gold.dim_customer`
- `banking_gold.dim_account`
- `banking_gold.dim_date`

Verify the connector and workspace endpoint in the UI before configuring scheduled refresh. The project does not store tokens or invent a connector endpoint.

## Free fallback

`export_local.py` produces CSV extracts from the local SQLite source for smoke testing and a refreshable import model. For a Databricks-only fallback, export the Gold Delta tables to a supported file location and point Power BI at that location using the supported connector.

The five-page report design and measures are in `measures.dax` and `docs/DASHBOARD_DESIGN.md`.
