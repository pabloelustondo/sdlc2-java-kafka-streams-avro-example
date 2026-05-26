# Sprint 2 Builder Agent Instructions  
## SDLC2 Java Kafka Streams Avro Example

**Repository:** `pabloelustondo/sdlc2-java-kafka-streams-avro-example`  
**Working branch:** `dev`  
**Baseline branch:** `main`  
**Current baseline commit reviewed:** `ebcbb010eb5c2e7d515d279353882753dfe0d3a7`  
**Primary goal:** complete the missing **Customer + Accounts one-to-many aggregation** vertical slice.

---

## 1. Executive Summary for the Builder Agent

The repository currently has a working **Account + Balance** vertical slice:

```text
input.account + input.account.balance
  join by accountId
  -> account.balance.enriched
```

This baseline includes:

```text
TopicNames.java
AccountBalanceMapper.java
AccountBalanceTopology.java
AccountBalanceTopologyTest.java
```

The next required implementation is the second, harder assignment slice:

```text
input.customer + input.account
  aggregate accounts by customerId
  -> customer.account.enriched
```

This is the missing part needed before the assignment can be considered complete.

---

## 2. Original Assignment Intent

The technical assignment evaluates:

```text
- Kafka producers and consumers
- Kafka Streams applications
- Avro-encoded events
- stream-table joins
- one-to-many relationships
- financial-services Customer / Account / Balance domain
```

The assignment has three input topics:

| Topic | Key | Value |
|---|---|---|
| `input.customer` | `customerId` | `BIAN_CUSTOMER` |
| `input.account` | `accountId` | `BIAN_ACCOUNT` |
| `input.account.balance` | `accountId` | `BIAN_BALANCE` |

The assignment requires two derived output topics:

| Topic | Meaning |
|---|---|
| `account.balance.enriched` | Account enriched with current balance |
| `customer.account.enriched` | Customer enriched with all owned accounts |

Part 1 is already implemented as a baseline.

Part 2 is the current sprint.

---

## 3. Sprint 2 Goal

Implement and test:

```text
Customer + Accounts one-to-many aggregation
```

Business requirement:

```text
A customer can own multiple accounts.
The customer enriched output must contain customer fields plus a list of owned accounts.
Account updates must propagate to customer.account.enriched.
```

Important sample relationship:

```text
CUST-001 owns ACC-1001 and ACC-1002.
CUST-002 owns ACC-2001.
```

The expected output for `CUST-001` must contain both:

```text
ACC-1001 CHECKING CAD 2021-03-15
ACC-1002 SAVINGS  CAD 2022-06-01
```

---

## 4. Strict Scope

### Implement now

```text
- Customer + Accounts topology
- Customer + Accounts mapper
- Internal aggregation model / serde if required
- TopologyTestDriver tests for customer.account.enriched
- Topic constants for input.customer and customer.account.enriched
```

### Do not implement in this sprint

```text
- Runtime Docker integration
- Producer CLI
- Consumer CLI
- Schema Registry runtime smoke test
- UI / extra frameworks
- Documentation expansion
- SDLC2 methodology changes
```

### Do not modify

```text
docs/sdlc2/**
docs/sdlc2-java-kafka-streams-avro-example_visual_design_docs/**
README.md
final-report.md
visual design docs
```

Small README/status updates can happen later in a docs-only commit after the implementation passes.

---

## 5. Non-Negotiable Design Constraints

### 5.1 Do not direct-join customer and account as-is

This is the central assignment trap.

```text
input.customer is keyed by customerId
input.account is keyed by accountId
```

Therefore, a direct join is not correct.

The account stream/table must be grouped by `customerId` first.

Correct design:

```text
KTable<customerId, BIAN_CUSTOMER>
    from input.customer

KTable<accountId, BIAN_ACCOUNT>
    from input.account

KTable<customerId, CustomerAccountsAggregate>
    by grouping accounts by customerId

KTable<customerId, ENRICHED_CUSTOMER_ACCOUNT>
    by joining Customer with grouped accounts

Output:
    customer.account.enriched keyed by customerId
```

### 5.2 Use current-state semantics

Use KTable/stateful semantics.

Do **not** use a windowed `KStream-KStream` join for the main logic.

Reason:

```text
The assignment asks for enriched current views and update propagation.
```

### 5.3 Use deterministic aggregation

The output account list must be deterministic.

Recommended behavior:

```text
- Internally store accounts in a map-like structure keyed by accountId.
- Before producing ENRICHED_CUSTOMER_ACCOUNT, emit accounts sorted by accountId.
```

This prevents:

```text
- duplicate accounts
- flaky tests
- unstable output ordering
- account update duplicates
```

### 5.4 Do not include balances in customer.account.enriched

The `customer.account.enriched` output contains:

```text
customerId
firstName
lastName
email
accounts[]
```

Each account in the list contains:

```text
accountId
accountType
currency
openedDate
```

Do not embed balance data in the customer output.

---

## 6. Recommended Implementation Structure

Add or update these files.

### Existing file to update

```text
src/main/java/com/pabloelustondo/sdlc2/kafka/streams/config/TopicNames.java
```

Add constants:

```java
public static final String INPUT_CUSTOMER = "input.customer";
public static final String CUSTOMER_ACCOUNT_ENRICHED = "customer.account.enriched";
```

### New implementation files

```text
src/main/java/com/pabloelustondo/sdlc2/kafka/streams/topology/CustomerAccountTopology.java
src/main/java/com/pabloelustondo/sdlc2/kafka/streams/mapper/CustomerAccountMapper.java
```

### Internal aggregate option

Kafka Streams grouped aggregations require a value SerDe for the aggregate state.

Preferred simple option for this sprint:

```text
Create an internal Avro schema for the grouped account aggregate.
```

Suggested path:

```text
src/main/avro/CUSTOMER_ACCOUNTS_AGGREGATE.avsc
```

Suggested generated class name:

```text
com.example.bian.internal.CUSTOMER_ACCOUNTS_AGGREGATE
```

Suggested schema shape:

```json
{
  "type": "record",
  "name": "CUSTOMER_ACCOUNTS_AGGREGATE",
  "namespace": "com.example.bian.internal",
  "fields": [
    {
      "name": "customerId",
      "type": "string"
    },
    {
      "name": "accounts",
      "type": {
        "type": "array",
        "items": {
          "type": "record",
          "name": "AggregatedCustomerAccount",
          "fields": [
            { "name": "accountId", "type": "string" },
            { "name": "accountType", "type": "string" },
            { "name": "currency", "type": "string" },
            { "name": "openedDate", "type": "string" }
          ]
        }
      }
    }
  ]
}
```

Why internal Avro is acceptable:

```text
- It is not an external output contract.
- It supports Kafka Streams state-store serialization.
- It avoids writing a custom JSON serde under deadline pressure.
- It keeps the project Avro-oriented.
```

Caution:

```text
Do not create internal Avro enums with duplicate names that conflict with existing generated Avro enums.
Use string for accountType in the internal aggregate.
```

Alternative:

```text
If the current code already has a reusable JSON/custom serde, it may be used for the aggregate.
But do not introduce a new framework just for this.
```

---

## 7. Recommended Topology Shape

Pseudo-code only. Adapt to the existing project style.

```java
public final class CustomerAccountTopology {

    private CustomerAccountTopology() {
    }

    public static Topology build(Properties props) {
        StreamsBuilder builder = new StreamsBuilder();

        // configure String serde
        // configure SpecificAvroSerde<BIAN_CUSTOMER>
        // configure SpecificAvroSerde<BIAN_ACCOUNT>
        // configure SpecificAvroSerde<CUSTOMER_ACCOUNTS_AGGREGATE>
        // configure SpecificAvroSerde<ENRICHED_CUSTOMER_ACCOUNT>

        KTable<String, BIAN_CUSTOMER> customers =
            builder.table(
                TopicNames.INPUT_CUSTOMER,
                Consumed.with(stringSerde, customerSerde)
            );

        KTable<String, BIAN_ACCOUNT> accounts =
            builder.table(
                TopicNames.INPUT_ACCOUNT,
                Consumed.with(stringSerde, accountSerde)
            );

        KGroupedTable<String, AggregatedCustomerAccount> accountsGroupedByCustomer =
            accounts.groupBy(
                (accountId, account) -> KeyValue.pair(
                    account.getCustomerId().toString(),
                    CustomerAccountMapper.toAggregatedAccount(account)
                ),
                Grouped.with(stringSerde, aggregatedCustomerAccountSerde)
            );

        KTable<String, CUSTOMER_ACCOUNTS_AGGREGATE> accountsByCustomer =
            accountsGroupedByCustomer.aggregate(
                CustomerAccountMapper::emptyAggregate,
                (customerId, account, aggregate) ->
                    CustomerAccountMapper.addOrUpdateAccount(customerId, account, aggregate),
                (customerId, account, aggregate) ->
                    CustomerAccountMapper.removeAccount(customerId, account, aggregate),
                Materialized.with(stringSerde, customerAccountsAggregateSerde)
            );

        KTable<String, ENRICHED_CUSTOMER_ACCOUNT> enriched =
            customers.join(
                accountsByCustomer,
                CustomerAccountMapper::toEnrichedCustomerAccount
            );

        enriched
            .toStream()
            .to(
                TopicNames.CUSTOMER_ACCOUNT_ENRICHED,
                Produced.with(stringSerde, enrichedCustomerAccountSerde)
            );

        return builder.build();
    }
}
```

Important: adapt type names to actual generated classes.

The exact helper methods are flexible. The behavior is not.

---

## 8. Mapper Requirements

Create:

```text
CustomerAccountMapper.java
```

Minimum mapping responsibilities:

```text
BIAN_ACCOUNT -> internal account summary
BIAN_CUSTOMER + CUSTOMER_ACCOUNTS_AGGREGATE -> ENRICHED_CUSTOMER_ACCOUNT
```

Output mapping must populate:

```text
customerId
firstName
lastName
email
accounts[]
```

Each output account must populate:

```text
accountId
accountType
currency
openedDate
```

Sort the output accounts by `accountId`.

Recommended helper methods:

```java
public static AggregatedCustomerAccount toAggregatedAccount(BIAN_ACCOUNT account)

public static CUSTOMER_ACCOUNTS_AGGREGATE emptyAggregate()

public static CUSTOMER_ACCOUNTS_AGGREGATE addOrUpdateAccount(
    String customerId,
    AggregatedCustomerAccount account,
    CUSTOMER_ACCOUNTS_AGGREGATE aggregate
)

public static CUSTOMER_ACCOUNTS_AGGREGATE removeAccount(
    String customerId,
    AggregatedCustomerAccount account,
    CUSTOMER_ACCOUNTS_AGGREGATE aggregate
)

public static ENRICHED_CUSTOMER_ACCOUNT toEnrichedCustomerAccount(
    BIAN_CUSTOMER customer,
    CUSTOMER_ACCOUNTS_AGGREGATE accounts
)
```

Implementation note:

```text
Since the internal aggregate stores an array, convert it temporarily to a LinkedHashMap or TreeMap keyed by accountId inside add/update/remove methods.
Then convert back to a sorted list.
```

---

## 9. Required Tests

Add:

```text
src/test/java/com/pabloelustondo/sdlc2/kafka/streams/topology/CustomerAccountTopologyTest.java
```

Use:

```text
TopologyTestDriver
SpecificAvroSerde
mock schema registry URL
```

No Docker. No broker. No real Schema Registry.

### Test 1: multiple accounts for one customer

Scenario:

```text
input.customer:
  CUST-001 Jane Doe

input.account:
  ACC-1001 CUST-001 CHECKING CAD 2021-03-15
  ACC-1002 CUST-001 SAVINGS  CAD 2022-06-01
```

Expected:

```text
output topic: customer.account.enriched
output key: CUST-001
accounts.size = 2
accounts contain ACC-1001 and ACC-1002
accounts sorted by accountId
```

Important:

```text
Kafka Streams may emit intermediate outputs.
Do not assume exactly one output record.
Read all output records and assert the latest record for key CUST-001.
```

### Test 2: account update propagation

Scenario:

```text
1. Send CUST-001 customer.
2. Send ACC-1001 CHECKING.
3. Read output.
4. Send updated ACC-1001 SAVINGS or changed openedDate/currency.
5. Read output again.
```

Expected:

```text
- customer output updates
- ACC-1001 appears only once
- updated fields are reflected
```

### Test 3: account arrives before customer

Scenario:

```text
1. Send ACC-1001 and ACC-1002 first.
2. Send CUST-001 later.
```

Expected:

```text
- No invalid output before customer exists if using inner join.
- Once customer arrives, output for CUST-001 contains both accounts.
```

### Test 4: existing tests remain green

Existing test must still pass:

```text
AccountBalanceTopologyTest
```

Final required command:

```bash
mvn clean test -DskipITs
```

If the repo uses only unit tests, also try:

```bash
mvn clean test
```

---

## 10. Expected Test Data Values

Use sample-aligned values where possible.

### Customer

```text
customerId: CUST-001
firstName: Jane
lastName: Doe
email: jane.doe@example.com
```

### Accounts

```text
ACC-1001
customerId: CUST-001
accountType: CHECKING
currency: CAD
openedDate: 2021-03-15
```

```text
ACC-1002
customerId: CUST-001
accountType: SAVINGS
currency: CAD
openedDate: 2022-06-01
```

Optional second customer scenario:

```text
CUST-002 John Smith
ACC-2001 CUST-002 CHECKING USD 2020-11-10
```

---

## 11. Git and Branch Instructions

Current workflow:

```text
main = account-balance baseline
dev  = Sprint 2 implementation
```

Before working:

```bash
git checkout main
git pull
git checkout -B dev
```

After implementation:

```bash
mvn clean test -DskipITs
git status --short
git diff --stat
```

Stage only relevant files:

```bash
git add pom.xml src/main/avro src/main/java src/test/java
```

Do not stage unrelated documentation cleanup unless explicitly requested.

Commit message:

```bash
git commit -m "feat: implement customer account aggregation topology"
```

Push:

```bash
git push -u origin dev
```

Open PR:

```text
dev -> main
```

PR title:

```text
Implement customer account aggregation topology
```

PR summary:

```md
This PR implements the second Kafka Streams vertical slice: Customer + Accounts one-to-many aggregation.

Included:
- input.customer KTable
- input.account regrouped by customerId
- deterministic account aggregation
- customer.account.enriched output
- mapper to ENRICHED_CUSTOMER_ACCOUNT
- TopologyTestDriver tests for multi-account customer, update propagation, and account-before-customer ordering

Validation:
mvn clean test -DskipITs
```

---

## 12. Do Not Break These Existing Baseline Behaviors

Existing Part 1 behavior must remain intact:

```text
input.account + input.account.balance
  -> account.balance.enriched
```

Do not rename these topics:

```text
input.account
input.account.balance
account.balance.enriched
```

Do not remove or weaken:

```text
AccountBalanceTopology.java
AccountBalanceMapper.java
AccountBalanceTopologyTest.java
```

Do not move existing package names unless required.

---

## 13. Known Repo Issue Not for This Sprint

There is a known nested visual docs folder:

```text
docs/sdlc2-java-kafka-streams-avro-example_visual_design_docs
```

Do not clean this during Sprint 2 unless Pablo explicitly asks.

This should be handled later in a separate docs cleanup commit:

```bash
git commit -m "docs: organize visual architecture documentation"
```

---

## 14. Review Checklist Before Returning

Before reporting back, answer:

```text
1. Did Customer + Accounts compile?
2. Did Account + Balance tests still pass?
3. Did Customer + Accounts tests pass?
4. Did mvn clean test -DskipITs pass?
5. Did you avoid Docker/runtime integration?
6. Did you avoid unrelated docs?
7. Did you use KTable/current-state semantics?
8. Did you avoid windowed KStream-KStream joins?
9. Did you group accounts by customerId before joining?
10. Is output keyed by customerId?
11. Is account list deterministic?
12. Does account update propagation avoid duplicates?
```

---

## 15. Return Format Required from Builder Agent

When finished, return exactly this structure:

```md
# Sprint 2 Result

## 1. Files changed
- ...

## 2. Design choices
- ...

## 3. Tests added
- ...

## 4. Test command
```bash
mvn clean test -DskipITs
```

## 5. Test result
- PASS / FAIL
- Include summary line.

## 6. Remaining blockers
- ...

## 7. Commit recommendation
Suggested commit:
```bash
git add pom.xml src/main/avro src/main/java src/test/java
git commit -m "feat: implement customer account aggregation topology"
```
```

---

## 16. Reviewer Notes

The next code review will check:

```text
- correct KTable use
- correct re-key/groupBy from accountId to customerId
- deterministic aggregation
- no duplicate accounts on update
- no balances in customer output
- generated Avro classes used
- no hand-written external DTOs replacing Avro contracts
- tests do not require Docker
- existing Part 1 tests still pass
- no unrelated doc churn
```

---

## 17. Final Acceptance Criteria for Sprint 2

Sprint 2 is complete only when:

```text
- customer.account.enriched topology exists
- customer.account.enriched mapper exists
- unit tests prove one customer with multiple accounts
- unit tests prove account update propagation
- unit tests prove account-before-customer ordering
- Account + Balance tests still pass
- mvn clean test -DskipITs passes
- changes are pushed to dev
- PR is open from dev to main
```

---

## 18. One-Sentence Target Outcome

By the end of Sprint 2, the repository should demonstrate both required assignment outputs:

```text
1. Account enriched with Balance
2. Customer enriched with all owned Accounts
```

with deterministic Kafka Streams topology tests proving the core logic without requiring a real Kafka broker.
