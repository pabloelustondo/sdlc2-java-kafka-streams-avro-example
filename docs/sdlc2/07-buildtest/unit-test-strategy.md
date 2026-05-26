# Unit Test Strategy

## Fixture Strategy

Use JSON fixtures from:

```text
src/test/resources/sample-data
```

Expected complete outputs:

```text
src/test/resources/expected-output
```

## Assertion Strategy

- Read all records from output topics.
- Group output records by key.
- Assert the latest output value per key.
- Do not assume only one output record per key because KTables may emit intermediate updates.

## Test Class Suggestions

```text
BankingTopologyAccountBalanceTest
BankingTopologyCustomerAccountTest
BankingTopologyUpdatePropagationTest
```
