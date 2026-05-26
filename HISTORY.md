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

## Current Delivery Position
- Done:
  - Account + Balance enrichment vertical slice
  - Avro class usage and mapper wiring
  - Passing unit test for first happy path
- Not done yet:
  - Customer + Accounts one-to-many aggregation
  - Related mapper and tests for customer.account.enriched

## Submission Contingency
If time runs out, this repository can still be submitted as:
- A working milestone with one complete vertical slice
- Clear implementation direction and next-step plan
- Test-backed progress, not only documentation
