# Current Project Status

## Snapshot Date
- 2026-05-26

## Objective
Build a public-safe Java + Kafka Streams + Avro solution for:
1. Account + Balance enrichment
2. Customer + Accounts one-to-many aggregation

## What Is Implemented Now
1. Topic constants for the first slice:
   - input.account
   - input.account.balance
   - account.balance.enriched
2. Topology for Account + Balance using inner KTable-KTable join by accountId.
3. Mapper from Account + Balance to EnrichedAccountBalance.
4. One TopologyTestDriver test using ACC-1001.
5. Maven test command validated locally.

## What Is Pending
1. Customer + Accounts aggregation topology.
2. Mapper to produce EnrichedCustomerAccount.
3. Unit tests for one-to-many aggregation and update propagation scenarios.
4. Optional runtime validation pass with local Kafka.

## Current Readiness
- Baseline/in-progress push readiness: High.
- Final assignment completion readiness: Partial until Customer + Accounts is implemented.

## Next Steps (Execution Order)
1. Implement Customer + Accounts topology (re-key/group by customerId).
2. Implement enriched customer mapper.
3. Add TopologyTestDriver tests:
   - multiple accounts per customer
   - account updates
   - ordering scenarios (account before customer)
4. Run full verification:
   - mvn clean test -DskipITs
   - optional local runtime smoke test

## Suggested Commit Reference Format
Include this in commit body for context:
- See HISTORY.md for milestone timeline.
- See CURRENT_PROJECT_STATUS.md for implemented scope and next steps.
