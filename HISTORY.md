# Project History

## 2026-05-25 - Baseline Repository Setup
- Repository created as public GitHub project.
- Starter kit content restored and aligned with repository root.
- Baseline scaffold committed and pushed.
- Baseline commit: e504b6abfca41a4349e843c7eaff4b7c150477b5

## 2026-05-26 - Vertical Slice 1 (Account + Balance)
- Implemented first working Kafka Streams vertical slice.
- Implemented inner KTable-KTable join:
  - input.account (key: accountId)
  - input.account.balance (key: accountId)
  - output: account.balance.enriched (key: accountId)
- Added topic constants and Account+Balance mapper.
- Added one TopologyTestDriver unit test for ACC-1001.
- Verified Maven test execution without Docker.

## 2026-05-26 - Sprint 2 (Customer + Accounts One-to-Many)
- Implemented Customer + Accounts topology on dev branch.
- Added customer-focused topic constants and output wiring:
  - input.customer (key: customerId)
  - customer.account.enriched (key: customerId)
- Implemented re-key/group by customerId and deterministic account aggregation by accountId.
- Added internal Avro aggregate model for stateful grouped accounts:
  - src/main/avro/CUSTOMER_ACCOUNTS_AGGREGATE.avsc
- Added CustomerAccountMapper and CustomerAccountTopology.
- Added TopologyTestDriver tests for:
  - multi-account customer (CUST-001 with ACC-1001 and ACC-1002)
  - account update propagation without duplicates
  - account-before-customer ordering
- Verified unit tests pass locally with:
  - mvn clean test -DskipITs

## Current Delivery Position
- Done:
  - Account + Balance enrichment vertical slice
  - Customer + Accounts one-to-many aggregation vertical slice
  - Avro class usage and mapper wiring for both outputs
  - TopologyTestDriver tests for both slices
- Pending follow-up:
  - Reviewer agent pass and optional cleanup pass
  - Optional runtime validation with local Kafka

## Submission Contingency
If time runs out, this repository can still be submitted as:
- A working milestone with one complete vertical slice
- Clear implementation direction and next-step plan
- Test-backed progress, not only documentation
