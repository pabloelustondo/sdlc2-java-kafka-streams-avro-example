# Java Kafka Streams Assignment — Submission Summary

**Candidate:** Pablo Miguel Elustondo  
**Repository:** https://github.com/pabloelustondo/sdlc2-java-kafka-streams-avro-example  
**Project:** SDLC2 Java Kafka Streams Avro Example  
**Validation level completed:** Unit testing with Kafka Streams `TopologyTestDriver`  
**Next validation step:** Integration testing with real Kafka / Schema Registry runtime

---

## 1. Original Request

The technical assignment asked for a Java Kafka Streams solution in a financial-services domain using Customer, Account, and Balance data. The goal was to consume independently arriving Avro-encoded events and produce enriched downstream views.

The assignment defined three input domains:

- `Customer`
- `Account`
- `Balance`

It also required two derived output topics:

- `account.balance.enriched` — account data enriched with balance information
- `customer.account.enriched` — customer data enriched with all accounts owned by the customer

The assignment specifically evaluated Kafka producers/consumers, Kafka Streams processing, Avro event contracts, stream-table joins, and one-to-many relationships.

---

## 2. Business Interpretation

The business problem is a real-time enrichment problem.

Customer, Account, and Balance events arrive independently. That is useful for event ownership and separation of concerns, but downstream consumers often need a more complete business view. For example:

- An account consumer may need the current account information together with its latest balance.
- A customer consumer may need the customer profile together with the full set of accounts owned by that customer.

Without a shared enrichment layer, every downstream consumer would need to rebuild the same stateful joins. That creates duplicated logic, inconsistent results, and operational complexity.

This solution centralizes the enrichment logic in Kafka Streams and publishes business-ready views to derived topics.

---

## 3. Input and Output Topic Analysis

### Input Topics

| Topic | Key | Value |
|---|---|---|
| `input.customer` | `customerId` | `CUSTOMER` |
| `input.account` | `accountId` | `ACCOUNT` |
| `input.account.balance` | `accountId` | `BALANCE` |

### Output Topics

| Topic | Key | Purpose |
|---|---|---|
| `account.balance.enriched` | `accountId` | Account enriched with latest balance |
| `customer.account.enriched` | `customerId` | Customer enriched with owned accounts |

### Key Technical Observations

The `Account + Balance` enrichment is a direct key-based join because both topics are keyed by `accountId`.

The `Customer + Accounts` enrichment is more complex. `Customer` is keyed by `customerId`, but `Account` is keyed by `accountId`. Therefore, accounts cannot be directly joined to customers without first regrouping accounts by `customerId`.

This was the main design point in the assignment:

```text
input.account keyed by accountId
        ↓
re-group by customerId
        ↓
aggregate accounts per customer
        ↓
join with input.customer keyed by customerId
        ↓
customer.account.enriched
```

---

## 4. Solution Design

The solution uses Kafka Streams as a stateful stream-processing layer. The design treats the input topics as current-state views, so the implementation uses `KTable` semantics rather than a windowed `KStream-KStream` join.

### Technology Choices

- Java 17
- Maven
- Apache Kafka Streams
- Avro generated classes from `src/main/avro`
- Confluent Avro SerDes / Schema Registry-compatible serialization
- Kafka Streams `TopologyTestDriver` for deterministic unit testing
- Docker Compose scaffold for future local runtime validation

### Part 1 — Account + Balance Enrichment

The Account + Balance flow reads:

```text
input.account
input.account.balance
```

Both streams are keyed by `accountId`, so the solution performs an inner `KTable-KTable` join:

```text
KTable<accountId, Account>
        +
KTable<accountId, Balance>
        =
KTable<accountId, EnrichedAccountBalance>
```

The output record contains account fields and embeds balance as a nested object.

This approach ensures that when a balance update arrives for an existing account, Kafka Streams can emit a new enriched account view with the latest balance.

### Part 2 — Customer + Accounts Aggregation

The Customer + Accounts flow reads:

```text
input.customer
input.account
```

The important challenge is that the account topic is keyed by `accountId`, while customer enrichment requires grouping by `customerId`.

The solution re-groups accounts by customer and aggregates them into a deterministic collection before joining with the customer table.

Conceptually:

```text
KTable<customerId, Customer>

KTable<accountId, Account>
        ↓ group by customerId
KTable<customerId, AccountsAggregate>
        ↓ join with Customer
KTable<customerId, EnrichedCustomerAccount>
        ↓
customer.account.enriched
```

The internal aggregate is map-like and keyed by `accountId` to avoid duplicate accounts during updates. The final account list is emitted in deterministic order so unit tests and output behavior remain stable.

---

## 5. Testing and Validation

The current validation focus is unit testing the Kafka Streams topology, not full runtime integration.

Unit testing is done with Kafka Streams `TopologyTestDriver`. This allows the topology to be exercised without starting Kafka, Docker, or Schema Registry.

### Unit Test Coverage

The unit tests validate the important business and topology scenarios:

- Account + Balance enrichment by `accountId`
- Account enriched output includes nested balance data
- Customer with multiple accounts produces one enriched customer view
- Account updates propagate to the customer output
- Account-before-customer ordering is handled
- Existing Account + Balance tests continue to pass after Customer + Accounts implementation

### Validation Command

```bash
mvn clean test -DskipITs
```

This command validates the unit-test layer and does not require Docker.

---

## 6. Current Status

The project has been structured as a public-safe Java/Kafka Streams example with the main implementation at the repository root and supporting delivery documentation under `docs/sdlc2/`.

Current implementation status:

- Avro schemas are included under `src/main/avro`.
- Topic names are centralized.
- Account + Balance enrichment has been implemented as a `KTable-KTable` join.
- Customer + Accounts aggregation has been implemented using account regrouping by `customerId`.
- Enriched output models use Avro-generated classes.
- Topology unit tests are in place using `TopologyTestDriver`.
- The project validates through Maven unit testing.
- Docker Compose/runtime scaffolding is present for the next integration phase.

The solution is currently validated at the unit-test level. This is the correct first validation step because it proves the stream-processing logic deterministically before adding broker/runtime complexity.

---

## 7. Next Steps

The next engineering step is integration validation with a real Kafka-compatible runtime.

Planned next steps:

1. Start local Kafka or Kafka-compatible infrastructure using Docker Compose.
2. Include Schema Registry or compatible Avro schema support.
3. Produce sample Customer, Account, and Balance events to the input topics.
4. Run the Kafka Streams application against the real runtime.
5. Consume and verify records from:
   - `account.balance.enriched`
   - `customer.account.enriched`
6. Compare actual output against expected fixture data.
7. Add integration-test automation using either Docker Compose scripting or Testcontainers.
8. Add runtime observability checks such as topic inspection, consumer lag, and application logging.

Unit testing is complete for the core topology behavior. Integration testing is intentionally treated as the next step because it validates infrastructure concerns such as topic creation, broker connectivity, Schema Registry configuration, and end-to-end serialization.

---

## 8. Engineering Approach

I treated the assignment as a small end-to-end delivery lifecycle rather than only a coding exercise.

The work was organized around:

- Understanding the business requirement
- Identifying Kafka topic contracts and keys
- Reviewing Avro data contracts
- Designing the Kafka Streams topology
- Implementing stateful joins and aggregations
- Testing with `TopologyTestDriver`
- Preparing the local runtime path for future integration validation
- Documenting design decisions, assumptions, and next steps

The SDLC2 documentation under `docs/sdlc2/` captures the supporting analysis and planning, while the root project remains a standard Java/Kafka implementation.

This approach keeps the project focused on the real problem: producing reliable enriched event streams from independently arriving Customer, Account, and Balance records.

---

## 9. Design Trade-Offs and Assumptions

### KTable over KStream Windowed Join

The problem is based on maintaining current enriched views, not correlating events within a time window. For that reason, the solution uses `KTable` semantics for stateful joins and aggregations.

### Inner Join for Account + Balance

The Account + Balance enrichment uses an inner join so that the enriched output is produced only when both the account and balance exist. This avoids producing output records with incomplete nested balance data.

### Map-Like Internal Aggregate for Customer Accounts

The Customer + Accounts aggregation uses map-like behavior internally to avoid duplicate account entries and to support account updates. The emitted account list is sorted by `accountId` to make output deterministic.

### Unit Testing Before Integration Testing

Topology unit tests are the first validation layer because they are fast, deterministic, and isolate Kafka Streams business logic. Integration testing with a real broker is the next layer and is planned after the topology is stable.

---

## 10. Submission Summary

This submission demonstrates a Kafka Streams solution for a financial-services enrichment use case.

It includes:

- Avro schemas and generated event models
- Kafka topic contract analysis
- Account + Balance enrichment
- Customer + Accounts one-to-many aggregation
- Stateful stream-processing design using `KTable`
- Deterministic unit tests using `TopologyTestDriver`
- Supporting architecture and SDLC2 documentation
- Docker/runtime scaffolding for the next integration step

The current stopping point is unit-tested topology validation. The next planned step is end-to-end integration testing with Kafka and Schema Registry.

---

## Optional Email Body

Hi Steven,

Please find below my submission for the Java/Kafka Streams technical assignment.

GitHub repository:  
https://github.com/pabloelustondo/sdlc2-java-kafka-streams-avro-example

The solution implements the Customer, Account, and Balance aggregation problem using Java, Kafka Streams, and Avro. It includes stateful Account + Balance enrichment, Customer + Accounts one-to-many aggregation, Avro-generated event models, and topology unit tests using Kafka Streams `TopologyTestDriver`.

The current validation level is unit testing of the Kafka Streams topology using Maven. The next planned step is integration testing with a real Kafka-compatible runtime and Schema Registry using the included Docker/runtime scaffolding.

Best regards,  
Pablo Miguel Elustondo  
416-509-9109  
pablo.elustondo@gmail.com  
https://www.linkedin.com/in/pabloelustondo
