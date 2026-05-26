# Sprint 2 Plan

## Goal
Complete the second vertical slice (Customer + Accounts one-to-many aggregation), validate with tests, and open a reviewer-ready PR from dev to main.

## Scope
1. Implement Customer + Accounts topology.
2. Add mapper and TopologyTestDriver tests for customer.account.enriched.
3. Push to dev and open PR to main for reviewer feedback.

## Work Plan

### 1) Implement Customer + Accounts Topology
- Create a topology class for customer.account.enriched.
- Read input.customer as KTable keyed by customerId.
- Read input.account as KTable keyed by accountId.
- Re-key/group accounts by customerId.
- Aggregate one-to-many accounts per customer into deterministic structure.
- Join customer with aggregated accounts and publish to customer.account.enriched.

Acceptance criteria:
- Topology compiles.
- Output topic is customer.account.enriched.
- Output key is customerId.
- Works with Avro generated classes from src/main/avro.

### 2) Mapper + Unit Tests
- Add mapper from Customer + Aggregated Accounts -> EnrichedCustomerAccount.
- Add TopologyTestDriver tests for:
  - Happy path: one customer with multiple accounts.
  - Update propagation: account update reflected in output.
  - Ordering scenario: account arrives before customer.
- Keep tests Docker-free and deterministic.

Acceptance criteria:
- mvn clean test -DskipITs passes locally.
- At least one test validates multiple accounts for one customer.
- At least one test validates update propagation.

### 3) Branch, Push, and PR Flow
- Develop only on dev branch.
- Commit in small logical chunks.
- Push dev to origin.
- Open PR: dev -> main.
- Request review and capture comments.

Acceptance criteria:
- PR includes clear summary of what is implemented and what is pending.
- CI/test command is included in PR description.
- Reviewer can comment directly on the implementation.

## Execution Order
1. Topology implementation.
2. Mapper implementation.
3. Unit tests.
4. Local test run.
5. Commit and push to dev.
6. Open PR to main.

## Risks and Mitigations
- Risk: duplicate/out-of-order account events produce unstable aggregation order.
  - Mitigation: use map-like aggregation keyed by accountId and stable output ordering.
- Risk: serializer/schema mismatch in tests.
  - Mitigation: use SpecificAvroSerde with mock schema registry URL.
- Risk: scope creep into runtime integration.
  - Mitigation: keep Sprint 2 focused on topology + unit tests only.

## Definition of Done (Sprint 2)
- Customer + Accounts topology implemented.
- Mapper implemented.
- Unit tests passing for core scenarios.
- Changes pushed to dev.
- PR open from dev to main with reviewer context.
