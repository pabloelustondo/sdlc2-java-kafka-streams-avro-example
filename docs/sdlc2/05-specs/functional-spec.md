# Functional Specification

## Feature 1 — Account Balance Enrichment

The system shall consume account and balance records and produce enriched account records.

### Input

- Account record keyed by `accountId`
- Balance record keyed by `accountId`

### Output

- Enriched account-balance record keyed by `accountId`

### Rules

- Output contains account fields.
- Output contains nested balance fields.
- Latest balance updates are reflected in output.

## Feature 2 — Customer Account Enrichment

The system shall consume customer and account records and produce enriched customer records.

### Input

- Customer record keyed by `customerId`
- Account record keyed by `accountId`

### Output

- Enriched customer-account record keyed by `customerId`

### Rules

- Output contains customer fields.
- Output contains a list of owned accounts.
- A customer may have multiple accounts.
- Account updates propagate to customer output.
