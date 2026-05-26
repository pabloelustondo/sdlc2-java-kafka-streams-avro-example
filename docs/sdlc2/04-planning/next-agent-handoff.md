# Next Agent Handoff — SDLC2 Java Kafka Streams Avro Example

**Target location in repo:** `docs/sdlc2/04-planning/next-agent-handoff.md`  
**Purpose:** Fast restart context for the next ChatGPT/Copilot-assisted session

---

## Current User Direction

The user will create a VS Code / GitHub project named:

```text
sdlc2-java-kafka-streams-avro-example
```

The user wants the repository to look like a normal Java Kafka project first, with SDLC2 methodology documentation placed under:

```text
docs/sdlc2/
```

not as 12 top-level folders.

---

## Core Assignment

Build a Java Kafka Streams application for:

```text
Customer, Account, and Balance Aggregation
```

Inputs:

```text
input.customer        key = customerId value = CUSTOMER
input.account         key = accountId  value = ACCOUNT
input.account.balance key = accountId  value = BALANCE
```

Outputs:

```text
account.balance.enriched
customer.account.enriched
```

The solution must use Avro event contracts and Kafka Streams joins/aggregations.

---

## Key Design Decision

Use KTables, not KStream-KStream windowed joins.

Reason:

```text
The assignment asks for current enriched views and latest updates.
```

Topology summary:

```text
Account KTable + Balance KTable by accountId
    -> account.balance.enriched

Account KTable grouped by customerId
    -> aggregate list of accounts per customer
    -> join with Customer KTable
    -> customer.account.enriched
```

The hardest part is the one-to-many customer/account relationship because `input.account` is keyed by `accountId`, but the customer output must be grouped by `customerId`.

---

## Public-Repo Constraints

Do not include:

```text
EY
BMO
Brunel
recruiter details
candidate submission details
unrelated resume content
```

Use generic language:

```text
financial-services domain
banking example
Customer, Account, and Balance aggregation
```

---

## Planned Project Shape

Root should contain normal Java project files:

```text
README.md
pom.xml
docker-compose.yml
src/main/java
src/main/avro
src/test/java
src/test/resources
scripts
docs
```

SDLC2 material goes here:

```text
docs/sdlc2/01-context
docs/sdlc2/02-intent
docs/sdlc2/03-benchmark
docs/sdlc2/04-planning
docs/sdlc2/05-specs
docs/sdlc2/06-vibepoc
docs/sdlc2/07-buildtest
docs/sdlc2/08-validate
docs/sdlc2/09-runtime
docs/sdlc2/10-observability
docs/sdlc2/11-learning
docs/sdlc2/12-aitools
```

---

## First Coding Target

Start with a failing topology unit test:

```text
shouldEnrichAccountWithBalance
```

Use:

```text
Kafka Streams TopologyTestDriver
```

No Docker or Kafka broker is needed for this first test.

Then implement the minimum topology and mapper code required to pass it.

---

## Recommended Work Order

1. Create repo skeleton.
2. Add this SDLC2 context/planning material.
3. Copy Avro schemas to `src/main/avro`.
4. Copy sample JSON to `src/test/resources/sample-data`.
5. Create `pom.xml`.
6. Generate Avro classes.
7. Build `BankingTopology`.
8. Write TopologyTestDriver tests.
9. Add Docker Compose runtime.
10. Add sample producer and output consumer.
11. Add validation report.
12. Prepare final report.

---

## Important Testing Note

The provided expected JSON files are examples, not complete expected results.

Complete tests should verify:

```text
ACC-1001, ACC-1002, ACC-2001 -> account.balance.enriched
CUST-001, CUST-002             -> customer.account.enriched
```

`CUST-001` should have two accounts. `CUST-002` should have one account.

---

## Prior Experience Note

The user has relevant prior experience building a metadata-driven Kafka file ingestion framework that turned repeated custom listener/parser work into configuration-driven onboarding. If referenced, keep it anonymized and describe it as an Avro-like schema-driven ingestion framework, not as proprietary details.

---

## Do Not Forget

The topic table is the source of truth:

```text
input.customer
input.account
input.account.balance
```

The later abbreviated task wording is less precise.

