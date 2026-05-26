# Architecture

## Purpose

This project implements a streaming enrichment pattern for a financial-services domain. It consumes independently arriving Customer, Account, and Balance events and produces enriched output topics for downstream consumers.

## Input Topics

| Topic | Key | Value |
|---|---|---|
| `input.customer` | `customerId` | `CUSTOMER` |
| `input.account` | `accountId` | `ACCOUNT` |
| `input.account.balance` | `accountId` | `BALANCE` |

## Output Topics

| Topic | Meaning |
|---|---|
| `account.balance.enriched` | Account enriched with current balance |
| `customer.account.enriched` | Customer enriched with owned accounts |

## Topology

```mermaid
flowchart LR
  A[input.account] --> AT[Account KTable by accountId]
  B[input.account.balance] --> BT[Balance KTable by accountId]
  AT --> ABJ[Join by accountId]
  BT --> ABJ
  ABJ --> ABE[account.balance.enriched]

  C[input.customer] --> CT[Customer KTable by customerId]
  A --> REKEY[Group account by customerId]
  REKEY --> AGG[Aggregate accounts list]
  CT --> CJ[Join customer with account list]
  AGG --> CJ
  CJ --> CAE[customer.account.enriched]
```

## Design Decisions

### Use KTables

The assignment requires latest updates to be reflected in the enriched outputs. KTables represent continuously updated entity state and are better suited than KStream-KStream windowed joins.

### Account + Balance Join

Both `input.account` and `input.account.balance` are keyed by `accountId`, so the account-balance enrichment is a direct KTable-KTable join.

### Customer + Accounts Join

The customer output is keyed by `customerId`, but account records arrive keyed by `accountId`. The account table must be grouped by `customerId` and aggregated into an account list before joining with the customer table.

## Open Implementation Notes

- Decide whether `account.balance.enriched` uses an inner join or left join. Inner join avoids producing an invalid output when balance is missing.
- For customer/account enrichment, preserve deterministic account ordering for test stability.
- Handle account updates using add/subtract aggregation semantics or a map-like aggregate keyed by accountId.
