# Expected Output Analysis

## Account Balance Enriched

Expected output topic:

```text
account.balance.enriched
```

Expected behavior:

- Key: `accountId`
- Value: account fields plus nested balance object
- One output should exist for every account that has a matching balance
- Later balance updates should produce updated enriched output

Full fixture:

```text
expected-output/account.balance.enriched.full.json
```

## Customer Account Enriched

Expected output topic:

```text
customer.account.enriched
```

Expected behavior:

- Key: `customerId`
- Value: customer fields plus array of owned accounts
- A customer with multiple accounts should have multiple items in the `accounts` array
- Account updates should propagate to the customer output

Full fixture:

```text
expected-output/customer.account.enriched.full.json
```

## Testing Note

Kafka Streams can emit intermediate records while building state. Tests should capture all output records and assert the latest value per key.
