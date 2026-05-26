# Test Strategy

## Test Levels

### 1. Topology Unit Tests

Use Kafka Streams `TopologyTestDriver`.

Purpose:

- Validate stream-processing logic without starting Kafka.
- Test joins, grouping, aggregation, and update propagation.
- Use sample JSON as test fixtures.

These tests should run with:

```bash
mvn test
```

### 2. Integration Smoke Test

Use Docker Compose or Testcontainers to run Kafka and Schema Registry.

Purpose:

- Validate topic creation.
- Validate Avro serialization/deserialization.
- Validate producer and consumer behavior.
- Validate the application starts against a real Kafka broker.

### 3. Expected Output Validation

Use the complete expected-output fixtures:

```text
src/test/resources/expected-output/account.balance.enriched.full.json
src/test/resources/expected-output/customer.account.enriched.full.json
```

The original sample expected files only show example records. The full fixtures in this starter pack include all records implied by the sample input data.

## Minimum Test Cases

| Test | Purpose |
|---|---|
| Account balance enrichment for one account | Verify direct join by `accountId` |
| Account balance enrichment for all accounts | Verify complete sample coverage |
| Customer with multiple accounts | Verify one-to-many aggregation for `CUST-001` |
| Customer with one account | Verify `CUST-002` output |
| Balance update | Verify latest balance propagation |
| Account update | Verify customer enriched output updates |
| Account before customer | Verify eventual enrichment when customer arrives |
| Missing balance | Verify chosen join behavior |

## Important Assertion Rule

Kafka Streams may emit intermediate records while state is being built. Tests should usually assert the final record per key, not assume there will be exactly one output event.
