# Kafka Topic Contracts

## Input Topics

| Topic | Key | Value Schema |
|---|---|---|
| `input.customer` | `customerId` | `BIAN_CUSTOMER` |
| `input.account` | `accountId` | `BIAN_ACCOUNT` |
| `input.account.balance` | `accountId` | `BIAN_BALANCE` |

## Output Topics

| Topic | Key | Value Schema |
|---|---|---|
| `account.balance.enriched` | `accountId` | `ENRICHED_ACCOUNT_BALANCE` |
| `customer.account.enriched` | `customerId` | `ENRICHED_CUSTOMER_ACCOUNT` |

## Partitioning Notes

- Account and balance topics must use `accountId` as the key to support co-partitioned joins.
- Customer output must be keyed by `customerId`.
- Account records require repartitioning/grouping by `customerId` for one-to-many customer aggregation.
