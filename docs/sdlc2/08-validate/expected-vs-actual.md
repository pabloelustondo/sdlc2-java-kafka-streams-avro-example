# Expected vs Actual

Use this document during validation.

## Account Balance Enriched

Expected fixture:

```text
expected-output/account.balance.enriched.full.json
```

Actual source:

```text
Kafka topic: account.balance.enriched
```

| Account ID | Expected | Actual | Result |
|---|---|---|---|
| ACC-1001 | Pending | Pending | Pending |
| ACC-1002 | Pending | Pending | Pending |
| ACC-2001 | Pending | Pending | Pending |

## Customer Account Enriched

Expected fixture:

```text
expected-output/customer.account.enriched.full.json
```

Actual source:

```text
Kafka topic: customer.account.enriched
```

| Customer ID | Expected | Actual | Result |
|---|---|---|---|
| CUST-001 | Pending | Pending | Pending |
| CUST-002 | Pending | Pending | Pending |
