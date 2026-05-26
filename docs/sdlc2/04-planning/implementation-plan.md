# Implementation Plan — SDLC2 Java Kafka Streams Avro Example

**Target location in repo:** `docs/sdlc2/04-planning/implementation-plan.md`  
**Project:** `sdlc2-java-kafka-streams-avro-example`  
**Status:** Execution plan before coding

---

## 1. Implementation Goal

Build a Java Kafka Streams application that consumes Avro-encoded Customer, Account, and Balance events and produces two enriched output topics:

```text
account.balance.enriched
customer.account.enriched
```

The project should demonstrate:

- Avro schemas and generated Java classes
- Kafka producers and consumers
- Kafka Streams KTable joins
- One-to-many aggregation
- Topology unit testing
- Local Kafka integration testing
- Clear SDLC2 documentation

---

## 2. Business Requirement Restated

Input data arrives as independent entity streams:

```text
Customer events
Account events
Balance events
```

Downstream systems need derived views:

```text
Account + latest Balance
Customer + all owned Accounts
```

The application must maintain these enriched views continuously as updates arrive.

---

## 3. Chosen Technical Approach

Use Kafka Streams with KTables.

Why:

- The assignment asks for latest updates to be reflected.
- The data behaves like current entity state.
- KTables naturally model continuously updated views.

Core state model:

```text
KTable<String, BIAN_CUSTOMER> customersById
KTable<String, BIAN_ACCOUNT> accountsById
KTable<String, BIAN_BALANCE> balancesByAccountId
```

Derived views:

```text
KTable<String, ENRICHED_ACCOUNT_BALANCE> enrichedAccountBalanceByAccountId
KTable<String, ENRICHED_CUSTOMER_ACCOUNT> enrichedCustomerAccountByCustomerId
```

---

## 4. Topology Design

### 4.1 Account + Balance enrichment

Input:

```text
input.account         key = accountId
input.account.balance key = accountId
```

Processing:

```text
accountsById.join(balancesByAccountId, mapper::toEnrichedAccountBalance)
```

Output:

```text
account.balance.enriched key = accountId
```

Recommended join type:

```text
KTable-KTable inner join
```

Reason: the enriched account schema requires a non-null nested balance object.

---

### 4.2 Customer + Accounts enrichment

Input:

```text
input.customer key = customerId
input.account  key = accountId
```

Problem:

```text
Account events are keyed by accountId, but customer enrichment requires grouping by customerId.
```

Processing:

```text
accountsById
  .groupBy((accountId, account) -> KeyValue.pair(account.getCustomerId(), toCustomerAccount(account)))
  .aggregate(AccountList::new, addOrReplaceAccount, removeAccount)
  .join(customersById or leftJoin from customersById, mapper::toEnrichedCustomerAccount)
```

Output:

```text
customer.account.enriched key = customerId
```

The customer output contains customer fields and an array of accounts. It does not include balances.

---

## 5. Implementation Phases

### Phase 1 — Repository bootstrap

Deliverables:

```text
README.md
.gitignore
LICENSE
pom.xml placeholder
docs/sdlc2 baseline docs
```

Acceptance criteria:

- Repository opens cleanly in VS Code.
- Maven project structure is present.
- SDLC2 docs are under `docs/sdlc2/`.

---

### Phase 2 — Schemas and fixtures

Deliverables:

```text
src/main/avro/*.avsc
src/test/resources/sample-data/*.json
```

Acceptance criteria:

- Avro plugin can generate Java classes.
- Test resources contain all input and expected-output examples.

---

### Phase 3 — Maven build

Recommended dependencies:

```text
org.apache.kafka:kafka-streams
org.apache.kafka:kafka-streams-test-utils
org.apache.avro:avro
io.confluent:kafka-avro-serializer
org.junit.jupiter:junit-jupiter
org.assertj:assertj-core
com.fasterxml.jackson.core:jackson-databind
org.testcontainers:kafka or redpanda module, optional
```

Recommended plugins:

```text
maven-compiler-plugin
avro-maven-plugin
maven-surefire-plugin
maven-failsafe-plugin, optional for integration tests
```

Acceptance criteria:

```bash
mvn clean test
```

runs successfully, even before all tests are added.

---

### Phase 4 — Topology implementation

Suggested classes:

```text
BankingStreamsApplication.java
BankingTopology.java
EnrichmentMapper.java
KafkaConfig.java
```

Responsibilities:

| Class | Responsibility |
|---|---|
| `BankingStreamsApplication` | Main entry point for running the app |
| `BankingTopology` | Builds and returns the Kafka Streams topology |
| `EnrichmentMapper` | Converts input Avro records into enriched output Avro records |
| `KafkaConfig` | Centralizes topic names, application ID, SerDes config |

Acceptance criteria:

- Topology builds without connecting to a broker.
- Topic names are constants.
- Mapping code is isolated from topology wiring.

---

### Phase 5 — Topology unit tests

Use `TopologyTestDriver`.

Suggested test class:

```text
src/test/java/com/pabloelustondo/sdlc2/kafka/streams/topology/BankingTopologyTest.java
```

Minimum tests:

| Test | Input | Expected |
|---|---|---|
| `shouldEnrichAccountWithBalance` | `ACC-1001` account + balance | One enriched account output |
| `shouldEmitAllEnrichedAccounts` | All accounts + balances | Three enriched account outputs eventually |
| `shouldAggregateAccountsByCustomer` | `CUST-001` + two accounts | Customer output has two accounts |
| `shouldCreateCustomerViewForSecondCustomer` | `CUST-002` + `ACC-2001` | Customer output has one account |
| `shouldPropagateBalanceUpdate` | Updated balance for existing account | New enriched account output |
| `shouldPropagateAccountUpdateToCustomer` | Updated account for customer | New customer enriched output |

Acceptance criteria:

```bash
mvn test
```

passes consistently without Docker or Kafka running.

---

### Phase 6 — Sample producer and output consumer

Suggested classes:

```text
SampleDataProducer.java
OutputVerifierConsumer.java
```

Producer responsibilities:

- Read JSON fixtures.
- Convert JSON to generated Avro objects.
- Publish records with correct keys.

Correct keys:

| Source file | Topic | Key |
|---|---|---|
| `customers.json` | `input.customer` | `customerId` |
| `accounts.json` | `input.account` | `accountId` |
| `balances.json` | `input.account.balance` | `accountId` |

Consumer responsibilities:

- Read from output topics.
- Print compact JSON output.
- Optionally compare against expected records.

---

### Phase 7 — Local runtime

Use Docker Compose for local Kafka runtime.

Recommended runtime choices:

```text
Confluent Kafka + Schema Registry
or
Redpanda with schema registry support
```

For this project, Confluent is the safest default because Avro + Schema Registry is a common enterprise Kafka combination.

Root runtime file:

```text
docker-compose.yml
```

Helper scripts:

```text
scripts/create-topics.sh
scripts/produce-sample-data.sh
scripts/consume-output-topics.sh
scripts/reset-local-kafka.sh
```

Acceptance criteria:

1. Start Kafka locally.
2. Create topics.
3. Run the Streams app.
4. Produce sample data.
5. Consume enriched output records.
6. Confirm the output matches expected shape.

---

### Phase 8 — Integration validation

Two acceptable options:

#### Option A — Documented Docker demo

Run commands manually and capture results in:

```text
docs/runbook.md
docs/sdlc2/08-validate/validation-report.md
```

#### Option B — Automated integration test

Use Testcontainers and Maven Failsafe:

```text
src/test/java/.../integration/BankingStreamsIntegrationTest.java
```

Acceptance criteria:

- Real Kafka broker starts.
- Avro serialization/deserialization works.
- Streams app starts.
- Output topics receive enriched records.

For a take-home assignment, Option A plus strong unit tests may be acceptable. Option B is stronger.

---

## 6. Test Strategy

Use two levels of tests.

### 6.1 Topology unit tests

Tool:

```text
TopologyTestDriver
```

Purpose:

```text
Validate business logic without real Kafka.
```

What it proves:

- Joins work.
- Grouping works.
- Aggregation works.
- Updates propagate.
- Output models are correct.

What it does not prove:

- Broker connectivity.
- Real topic setup.
- Real Schema Registry behavior.
- Docker runtime.

### 6.2 Integration tests or runtime demo

Tool:

```text
Docker Compose or Testcontainers
```

Purpose:

```text
Validate the full runtime path with Kafka and Avro serialization.
```

What it proves:

- Kafka topics work.
- Producers publish records.
- Consumers read records.
- Schema Registry configuration works.
- Kafka Streams app runs against a broker.

---

## 7. Expected Complete Outputs for Testing

The provided expected JSON files show examples. Complete tests should expect more records.

### Account-balance outputs

Expected enriched records for:

```text
ACC-1001
ACC-1002
ACC-2001
```

### Customer-account outputs

Expected customer views:

```text
CUST-001 -> ACC-1001, ACC-1002
CUST-002 -> ACC-2001
```

Tests should handle intermediate emissions. Kafka Streams may emit multiple customer records as accounts are added. Assert the final state for each key when appropriate.

---

## 8. Risks and Design Decisions

| Risk / Question | Decision |
|---|---|
| Topic naming inconsistency in README | Use explicit topic table names as authoritative |
| Account output before balance exists | Use inner join to avoid null nested balance |
| Customer output before accounts exist | Use left join if empty account list is acceptable; otherwise filter empty lists |
| Account keyed by accountId but grouped by customerId | Re-key/group accounts by customerId before aggregation |
| Generated Avro class names are uppercase | Keep mapper layer clean; avoid leaking awkward names everywhere |
| Public repo confidentiality | Use generic banking wording; exclude opportunity-specific content |
| Unit tests vs integration tests | Use both if time allows; unit tests are mandatory |

---

## 9. Definition of Done

Minimum completion:

- Maven project compiles.
- Avro classes are generated.
- Kafka Streams topology is implemented.
- Account + Balance enrichment works.
- Customer + Accounts aggregation works.
- Topology unit tests pass.
- README explains how to run tests.
- SDLC2 docs capture context and plan.

Strong completion:

- Docker Compose starts Kafka and Schema Registry.
- Sample producer publishes Avro records.
- Output consumer verifies enriched topics.
- Integration test or documented runtime demo is included.
- Final report explains design tradeoffs and test evidence.

---

## 10. Next-Agent Execution Checklist

When resuming in VS Code:

1. Confirm repository name is `sdlc2-java-kafka-streams-avro-example`.
2. Confirm SDLC2 docs are under `docs/sdlc2/`.
3. Confirm schemas are copied to `src/main/avro`.
4. Confirm sample data is copied to `src/test/resources/sample-data`.
5. Create or review `pom.xml`.
6. Generate Avro classes with Maven.
7. Implement `BankingTopology` skeleton.
8. Write `shouldEnrichAccountWithBalance` test first.
9. Implement mapper code needed to pass the first test.
10. Add customer aggregation tests.
11. Add runtime Docker setup.
12. Update README and final report.

Recommended first command after project skeleton exists:

```bash
mvn clean test
```

