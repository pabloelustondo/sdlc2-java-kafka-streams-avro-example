# Sample Data Analysis

## Input Sample Files

```text
sample-data/customers.json
sample-data/accounts.json
sample-data/balances.json
```

## Customers

The sample contains 2 customers:

| Customer ID | Name | Email |
|---|---|---|
| `CUST-001` | Jane Doe | jane.doe@example.com |
| `CUST-002` | John Smith | john.smith@example.com |

## Accounts

The sample contains 3 accounts:

| Account ID | Customer ID | Type | Currency | Opened Date |
|---|---|---|---|---|
| `ACC-1001` | `CUST-001` | CHECKING | CAD | 2021-03-15 |
| `ACC-1002` | `CUST-001` | SAVINGS | CAD | 2022-06-01 |
| `ACC-2001` | `CUST-002` | CHECKING | USD | 2020-11-10 |

## Balances

The sample contains 3 balances:

| Account ID | Available | Ledger | Timestamp |
|---|---:|---:|---|
| `ACC-1001` | 1250.75 | 1300.75 | 2026-04-08T10:30:00Z |
| `ACC-1002` | 9800.5 | 9800.5 | 2026-04-08T10:30:00Z |
| `ACC-2001` | 300.0 | 450.0 | 2026-04-08T10:30:00Z |

## Benchmark Implication

The sample data implies complete expected outputs for:

- 3 account-balance enriched records.
- 2 customer-account enriched records.

The original sample output files show examples, while this starter pack includes full expected-output fixtures.
