# Power BI dashboard design

## Banking Executive Overview

Cards: Total Customers, Total Accounts, Total Transaction Value, Total Transactions, Total Deposits, Total Withdrawals, Active Accounts, Total Loan Portfolio. Add daily transaction trend, channel mix, payment-type mix, customer risk distribution, account-type distribution, and branch performance.

## Fraud Monitoring

Cards: Total Fraud Alerts, High Risk Alerts, Critical Alerts, Suspicious Transaction Value, Pending Investigations, Average Risk Score. Add alert trend, detection-rule bar chart, severity donut, top suspicious accounts, channel breakdown, and investigation-status table. Use transaction/account drill-through to an alert detail page.

## Transaction Analytics

Add UPI/NEFT/RTGS/IMPS distribution, debit versus credit, success versus failure, amount distribution, hourly/daily patterns, and top locations. Add date/channel/status slicers.

## Customer and Account Analytics

Add customer segmentation, account types, active/inactive status, customer risk distribution, and balance distribution. Use customer-to-account drill-through.

## Loan Analytics

Add total portfolio, loan types, EMI collection, outstanding amount, overdue loans, and delinquency trend. Use `loan_id` and `customer_id` for detail tooltips.
