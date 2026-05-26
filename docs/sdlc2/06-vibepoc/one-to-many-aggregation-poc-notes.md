# One-to-Many Aggregation POC Notes

## Goal

Prove that accounts keyed by `accountId` can be regrouped by `customerId` and aggregated into a customer-owned account collection.

## Key Challenge

A plain list can duplicate accounts if the same account is updated. A safer aggregate is a structure keyed by `accountId`, then converted to a sorted list for output.

## Expected Behavior

- `CUST-001` receives `ACC-1001` and `ACC-1002`.
- `CUST-002` receives `ACC-2001`.
- Account updates replace the existing account in the aggregate.
