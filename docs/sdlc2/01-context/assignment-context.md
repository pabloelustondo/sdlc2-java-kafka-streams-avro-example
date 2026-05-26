# Assignment Context — SDLC2 Java Kafka Streams Avro Example

**Target location in repo:** `docs/sdlc2/01-context/assignment-context.md`  
**Public repository name:** `sdlc2-java-kafka-streams-avro-example`  
**Audience:** Human reviewer, future AI agent, and project maintainer  
**Status:** Context baseline before implementation

---

## 1. Purpose of This Document

This document captures the business and technical context for a Java Kafka Streams assignment involving Customer, Account, and Balance events. It is intended to help the next development session continue from a stable understanding without re-discovering the problem.

The repository should be public-safe and portfolio-friendly. It should not expose recruiter emails, client names from the opportunity, private candidate details, or unrelated files. The implementation should read as a neutral Java/Kafka/Avro example.

---

## 2. Public Project Identity

Use the following public GitHub repository name:

```text
sdlc2-java-kafka-streams-avro-example
```

Suggested README title:

```md
# SDLC2 Java Kafka Streams Avro Example

Customer, Account, and Balance Aggregation using Kafka Streams and Avro
```

Recommended Java package:

```text
com.pabloelustondo.sdlc2.kafka.streams
```

The public project should present itself as a generic financial-services streaming example, not as a company-specific or recruiter-specific submission.

---

## 3. Source Assignment Summary

The provided assignment is titled:

```text
Kafka Streams Technical Assignment
Customer, Account, and Balance Aggregation
```

The assignment evaluates the ability to design and implement:

- Kafka producers
- Kafka consumers
- Kafka Streams applications
- Avro-encoded events
- Stream-table joins
- One-to-many relationships
- Financial-services domain modeling

The assignment allows the runtime stack to use Confluent, Apache Kafka, or Redpanda. The implementation should still be written against standard Java Kafka APIs and Kafka Streams APIs so that it remains portable.

---

## 4. Business Context

The domain contains three independent event types:

```text
Customer
Account
Balance
```

Business rules:

- A Customer can own multiple Accounts.
- Each Account has a Balance.
- Customer, Account, and Balance events arrive independently.
- Downstream systems require enriched views rather than reconstructing relationships themselves.

Business requirement:

> Build a Kafka Streams application that consumes independently arriving Customer, Account, and Balance events, maintains stateful views, and produces enriched output topics for downstream systems.

The solution is not a bug fix. It is a data enrichment and stateful aggregation problem.

---

## 5. Input Topics

The README topic table should be treated as authoritative.

| Topic | Key | Value Schema | Meaning |
|---|---|---|---|
| `input.customer` | `customerId` | `CUSTOMER` | Customer master data |
| `input.account` | `accountId` | `ACCOUNT` | Account master data and ownership |
| `input.account.balance` | `accountId` | `BALANCE` | Current account balance snapshot |

Note: The task text later uses shortened topic names such as `account` and `.customer`. Use the explicit topic table names for implementation.

---

## 6. Output Topics

| Topic | Output Model | Meaning |
|---|---|---|
| `account.balance.enriched` | `ENRICHED_ACCOUNT_BALANCE` | Account enriched with nested balance data |
| `customer.account.enriched` | `ENRICHED_CUSTOMER_ACCOUNT` | Customer enriched with all owned accounts |

---

## 7. Available Schemas

The provided Avro schema files are:

```text
CUSTOMER.avsc
ACCOUNT.avsc
BALANCE.avsc
ENRICHED_ACCOUNT_BALANCE.avsc
ENRICHED_CUSTOMER_ACCOUNT.avsc
```

Observed schema names and namespaces:

| File | Avro record name | Namespace | Notes |
|---|---|---|---|
| `CUSTOMER.avsc` | `BIAN_CUSTOMER` | `com.example.bian` | Fields: `customerId`, `firstName`, `lastName`, `email` |
| `ACCOUNT.avsc` | `BIAN_ACCOUNT` | `com.example.bian` | Fields: `accountId`, `customerId`, `accountType`, `currency`, `openedDate` |
| `BALANCE.avsc` | `BIAN_BALANCE` | `com.example.bian` | Fields: `accountId`, `availableBalance`, `ledgerBalance`, `asOfTimestamp` |
| `ENRICHED_ACCOUNT_BALANCE.avsc` | `ENRICHED_ACCOUNT_BALANCE` | `com.example.bian.enriched` | Account fields plus nested `AccountBalance` |
| `ENRICHED_CUSTOMER_ACCOUNT.avsc` | `ENRICHED_CUSTOMER_ACCOUNT` | `com.example.bian.enriched` | Customer fields plus array of `CustomerAccount` |

Implementation note: Generated Java classes may have uppercase names because the Avro record names are uppercase. Keep mapping logic clean and isolate generated class usage behind mapper/helper code where useful.

---

## 8. Available Sample Data

The sample JSON files are useful as test fixtures.

```text
customers.json
accounts.json
balances.json
account.balance.enriched.json
customer.account.enriched.json
```

### Input fixtures

`customers.json` contains two customers:

```text
CUST-001 Jane Doe
CUST-002 John Smith
```

`accounts.json` contains three accounts:

```text
ACC-1001 -> CUST-001 -> CHECKING -> CAD
ACC-1002 -> CUST-001 -> SAVINGS  -> CAD
ACC-2001 -> CUST-002 -> CHECKING -> USD
```

`balances.json` contains one balance for each account:

```text
ACC-1001
ACC-1002
ACC-2001
```

### Expected-output examples

`account.balance.enriched.json` shows one enriched account example for `ACC-1001`.

`customer.account.enriched.json` shows one enriched customer example for `CUST-001`, including two accounts: `ACC-1001` and `ACC-1002`.

Important: The provided expected-output files appear to be examples, not exhaustive golden outputs. A complete test suite should expect enriched output for all three accounts and both customers.

---

## 9. Main Technical Problem

The difficult part is not the Account + Balance join. That join is direct because both topics are keyed by `accountId`.

The difficult part is the Customer + Accounts one-to-many relationship:

```text
input.account is keyed by accountId
customer.account.enriched must be keyed by customerId
```

Therefore, accounts must be regrouped by `customerId` before they can be joined with customers.

Conceptual flow:

```text
input.account keyed by accountId
    -> group/re-key by customerId
    -> aggregate accounts into a list per customerId
    -> join with input.customer keyed by customerId
    -> produce customer.account.enriched
```

This is the main Kafka Streams design signal in the assignment.

---

## 10. Recommended Stream Semantics

Use KTables for the core processing.

Reason:

- The assignment asks for latest balance updates to be reflected in output.
- The outputs represent current enriched views.
- Customer, Account, and Balance behave like stateful entity tables.

Recommended topology semantics:

```text
KTable<customerId, Customer>
KTable<accountId, Account>
KTable<accountId, Balance>
```

Then:

```text
Account KTable + Balance KTable
    -> join by accountId
    -> account.balance.enriched
```

And:

```text
Account KTable
    -> groupBy customerId
    -> aggregate AccountList per customerId
    -> join with Customer KTable
    -> customer.account.enriched
```

Avoid using a KStream-KStream windowed join for the main solution. A windowed join would model events in time, while this assignment is asking for continuously maintained current views.

---

## 11. Expected Output Behavior

### Account + Balance enrichment

For each account with a matching balance, produce:

```json
{
  "accountId": "ACC-1001",
  "customerId": "CUST-001",
  "accountType": "CHECKING",
  "currency": "CAD",
  "openedDate": "2021-03-15",
  "balance": {
    "availableBalance": 1250.75,
    "ledgerBalance": 1300.75,
    "asOfTimestamp": "2026-04-08T10:30:00Z"
  }
}
```

Recommended join type: inner KTable-KTable join unless the schema is changed to allow nullable balance. The provided enriched account schema has a non-null nested `balance`, so emitting records before a balance exists would be unsafe unless nullability is added.

### Customer + Account enrichment

For customer `CUST-001`, produce customer fields plus all owned accounts:

```json
{
  "customerId": "CUST-001",
  "firstName": "Jane",
  "lastName": "Doe",
  "email": "jane.doe@example.com",
  "accounts": [
    {
      "accountId": "ACC-1001",
      "accountType": "CHECKING",
      "currency": "CAD",
      "openedDate": "2021-03-15"
    },
    {
      "accountId": "ACC-1002",
      "accountType": "SAVINGS",
      "currency": "CAD",
      "openedDate": "2022-06-01"
    }
  ]
}
```

The customer-enriched output does not include balances. It includes customer attributes and owned account attributes only.

---

## 12. Testing Interpretation

The sample data should drive tests.

Minimum expected assertions:

| Test | Expected outcome |
|---|---|
| Account + Balance for `ACC-1001` | Enriched account includes nested balance |
| All accounts + balances | Three enriched account outputs eventually exist |
| Customer `CUST-001` | Customer output includes two accounts |
| Customer `CUST-002` | Customer output includes one account |
| Balance update | New enriched account output is emitted |
| Account update | Customer enriched output is updated |
| Account before customer | Aggregated account state is retained and emitted when customer appears |

Use `TopologyTestDriver` for fast topology unit tests. Use Docker Compose or Testcontainers for at least one real Kafka/Schema Registry integration path.

---

## 13. Public vs Private Scope

Keep the public repository generic.

Do include:

- Generic banking domain example
- Java/Kafka/Avro implementation
- SDLC2 documentation
- Test strategy
- Local runtime instructions
- Anonymized prior experience if useful

Do not include:

- Recruiter email text
- Client or hiring company references from the opportunity
- Private candidate data
- Unrelated resume content
- Any document that appears to belong to another person

There was an unrelated resume visible in the working folder. Treat it as out-of-scope and do not use it for this project.

---

## 14. Relevant Prior Experience Note

Optional public-safe wording for context or final report:

> I previously designed and implemented a metadata-driven Kafka file ingestion framework after observing that developers were repeatedly writing custom Kafka listeners and parsing logic for each file format. The framework externalized file structure and processing rules into declarative metadata, turning new ingestion flows from custom development tasks into configuration-driven onboarding. Conceptually, it was similar to an Avro-style contract model: schemas defined structure, metadata expressed processing behavior, and the runtime framework applied parsing and validation consistently. This experience maps directly to this project’s use of Avro schemas, Kafka topics, and structured stream processing.

Keep this wording anonymized unless the repository remains private.

---

## 15. Next-Agent Handoff

Current decisions:

1. Public repository name: `sdlc2-java-kafka-streams-avro-example`.
2. Use normal Java/Maven project structure at repository root.
3. Put SDLC2 evidence under `docs/sdlc2/`, not as top-level folders.
4. Use the README topic table as authoritative:
   - `input.customer`
   - `input.account`
   - `input.account.balance`
   - `account.balance.enriched`
   - `customer.account.enriched`
5. Use KTable/stateful semantics for current enriched views.
6. Use `TopologyTestDriver` for topology unit tests.
7. Add Docker Compose or Testcontainers for real Kafka integration validation.
8. Keep public docs neutral and portfolio-safe.

Recommended next action:

> Create the repository skeleton, copy schemas and sample data into the standard Maven locations, create `pom.xml`, and implement the first failing `TopologyTestDriver` test for Account + Balance enrichment.
