# Databricks architecture

The platform is fully cloud-side inside Databricks. The generator writes synthetic NDJSON events to a workspace Volume. Auto Loader discovers only new files, Bronze preserves the raw event, Silver normalizes transactions, and Gold creates reporting marts.

```text
Generator -> Landing Volume -> Bronze -> Silver
                                      |-> Gold marts
                                      |-> Fraud Delta MERGE
                                      |-> Dashboard-ready views
                                      v
                              Published dashboard/email
```

The daily job runs at 10:00 AM IST. `fraud_detect` preserves history using `(event_id, detection_rule)` and updates legacy raw customer IDs to the shared `name_CUST_*` display contract. `dashboard_activity` and `fraud_dashboard_recent` are built for a single consolidated dashboard with common date windows.
