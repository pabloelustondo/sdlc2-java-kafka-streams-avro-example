# Code Review Handoff – Account + Balance Vertical Slice Baseline

**Repository:** `pabloelustondo/sdlc2-java-kafka-streams-avro-example`  
**Branch reviewed:** `main`  
**Commit reviewed:** `ebcbb010eb5c2e7d515d279353882753dfe0d3a7`  
**Commit message:** `feat: account-balance vertical slice baseline`  
**Purpose:** Code review + next-step guidance for the next VS Code / Copilot / agent iteration.

---

## 1. Executive Summary

This commit is a **good in-progress baseline**. It moves the repository from documentation/scaffold into real Java/Kafka Streams implementation.

### Review verdict

| Question | Answer |
|---|---|
| Is this reasonable to push to GitHub as a baseline? | **Yes** |
| Is this complete enough for final assignment submission? | **Not yet** |
| Is the Java code reasonable to show as first technical progress? | **Yes** |
| Is the assignment intent partially satisfied? | **Yes, Part 1 is addressed** |
| Biggest remaining gap | **Part 2: Customer + Accounts one-to-many aggregation** |

### Confidence

| Scenario | Confidence |
|---|---:|
| Push as in-progress baseline | **High** |
| Submit as final completed assignment | **Low-to-medium until Part 2 is implemented** |

The assignment expects a solution that demonstrates Kafka producers/consumers, Kafka Streams, Avro-encoded events, stream-table joins, and one-to-many relationships. The current commit implements the first meaningful Kafka Streams slice: **Account + Balance enrichment**. The second required output, **Customer + Accounts enrichment**, remains pending.

---

## 2. Assignment Alignment

The original assignment requires two derived output topics:

```text
account.balance.enriched
customer.account.enriched
```

The business requirements are:

```text
Customer owns multiple Accounts.
Each Account has a Balance.
Events arrive independently.
Downstream consumers need enriched views.
```

### Current commit coverage

| Assignment area | Current status | Notes |
|---|---|---|
| Avro schema usage | **Implemented / started** | Uses generated Avro classes. |
| Kafka Streams topology | **Implemented for Part 1** | Account + Balance only. |
| Account + Balance join | **Implemented** | Uses inner KTable-KTable join by `accountId`. |
| Output to `account.balance.enriched` | **Implemented** | Output key remains `accountId`. |
| TopologyTestDriver unit test | **Implemented** | One happy-path test. |
| Customer + Accounts aggregation | **Missing** | Required for final completion. |
| Output to `customer.account.enriched` | **Missing** | Required for final completion. |
| One-to-many relationship | **Designed but not implemented** | This is the main remaining assignment challenge. |
| Producer / consumer runtime flow | **Scaffolded / pending** | Not required for unit slice, but useful for final. |

---

## 3. What Changed in the Commit

GitHub shows the commit as:

```text
feat: account-balance vertical slice baseline
```

The commit description says it implements Account + Balance enrichment with an inner KTable-KTable join, mapper, and TopologyTestDriver test. It also adds project tracking docs and keeps current folders/files as-is for later review.

The relevant implementation files are:

```text
src/main/java/com/pabloelustondo/sdlc2/kafka/streams/config/TopicNames.java
src/main/java/com/pabloelustondo/sdlc2/kafka/streams/mapper/AccountBalanceMapper.java
src/main/java/com/pabloelustondo/sdlc2/kafka/streams/topology/AccountBalanceTopology.java
src/test/java/com/pabloelustondo/sdlc2/kafka/streams/topology/AccountBalanceTopologyTest.java
pom.xml
```

The commit also included status/history docs:

```text
CURRENT_PROJECT_STATUS.md
HISTORY.md
```

And visual design docs were included under a nested extracted folder path that should be cleaned up later:

```text
docs/sdlc2-java-kafka-streams-avro-example_visual_design_docs/...
```

---

## 4. CI / Build Status

The GitHub Actions run for the pushed commit is visible as:

```text
Java CI #2
Commit: ebcbb01
Branch: main
Duration: 43s
Status: Success
```

There is one GitHub Actions warning related to Node.js 20 deprecation in GitHub Actions runner tooling. This is **not a Java/Kafka code failure**. It can be handled later by updating GitHub Actions versions or runner settings if needed.

### Local command to keep using

Prefer this as the fast validation command:

```bash
mvn clean test -DskipITs
```

If the environment has no `mvn` command installed, use Maven Wrapper if present:

```bash
./mvnw clean test -DskipITs
```

or install Maven locally.

---

## 5. Detailed Code Review

### 5.1 `TopicNames.java`

Current direction is good.

The file centralizes topic names for the Account + Balance slice:

```text
input.account
input.account.balance
account.balance.enriched
```

### Good

- Avoids string literals scattered across topology and tests.
- Makes future Part 2 topic additions straightforward.

### Next improvement

Add the missing Part 2 constants when implementing Customer + Accounts:

```java
public static final String INPUT_CUSTOMER = "input.customer";
public static final String OUTPUT_CUSTOMER_ACCOUNT_ENRICHED = "customer.account.enriched";
```

---

### 5.2 `AccountBalanceTopology.java`

The topology is directionally correct.

It reads:

```text
input.account
input.account.balance
```

as KTables and joins them by key:

```text
accountId
```

Then it writes the enriched output to:

```text
account.balance.enriched
```

### Good

- Uses KTable-KTable join, which is the correct abstraction for current-state enrichment.
- Avoids a windowed KStream-KStream join, which would be weaker for the assignment because the assignment asks for latest balance updates to be reflected.
- Keeps output keyed by `accountId`.
- Uses Specific Avro SerDes.

### Concerns / improvements

1. **Formatting is rough**  
   The raw GitHub view shows the Java source compressed into one long line. This is probably formatting-related. It does not necessarily break compilation, but it hurts reviewer confidence.

2. **Raw type usage should be cleaned up**  
   The raw source appears to use raw `SpecificAvroSerde` / `KTable` types in places. Prefer explicit generics.

Recommended style:

```java
SpecificAvroSerde<BIAN_ACCOUNT> accountSerde = avroSerde(schemaRegistryUrl);
SpecificAvroSerde<BIAN_BALANCE> balanceSerde = avroSerde(schemaRegistryUrl);
SpecificAvroSerde<ENRICHED_ACCOUNT_BALANCE> enrichedSerde = avroSerde(schemaRegistryUrl);

KTable<String, BIAN_ACCOUNT> accounts =
    builder.table(TopicNames.INPUT_ACCOUNT, Consumed.with(Serdes.String(), accountSerde));

KTable<String, BIAN_BALANCE> balances =
    builder.table(TopicNames.INPUT_ACCOUNT_BALANCE, Consumed.with(Serdes.String(), balanceSerde));

KTable<String, ENRICHED_ACCOUNT_BALANCE> enriched =
    accounts.join(balances, AccountBalanceMapper::toEnriched);
```

3. **Serde helper can be typed**  
   Prefer:

```java
private static <T extends SpecificRecord> SpecificAvroSerde<T> avroSerde(String schemaRegistryUrl)
```

This improves compile-time clarity.

---

### 5.3 `AccountBalanceMapper.java`

The mapper is good for the first slice.

It creates the nested enriched balance object and copies account fields into the enriched output.

### Good

Maps:

```text
accountId
customerId
accountType
currency
openedDate
availableBalance
ledgerBalance
asOfTimestamp
```

### Concerns / improvements

1. **Enum conversion should be watched**  
   Current implementation converts account type by name:

```java
com.example.bian.enriched.AccountType.valueOf(account.getAccountType().name())
```

This is acceptable if input and output enums are guaranteed to have the same names. If not, this can throw at runtime.

2. **No null handling yet**  
   This is acceptable for the happy path and provided fixture data, but final code should be clear about assumptions.

3. **Part 1 uses inner join**  
   Since the join is inner, the mapper should only be called when both account and balance exist. That is reasonable.

---

### 5.4 `AccountBalanceTopologyTest.java`

The test is valuable and proves the topology is real.

### Good

- Uses `TopologyTestDriver`.
- Uses mock Schema Registry URL.
- Does not require Docker, Kafka, or a real Schema Registry.
- Pipes an account and a balance for `ACC-1001`.
- Reads from the output topic.
- Asserts output key and nested balance fields.

### Improvements

1. **Align test data with sample fixtures**  
   The current test uses:

```text
currency = USD
openedDate = 2024-01-05
availableBalance = 4200.50
ledgerBalance = 4300.75
timestamp = 2026-05-25T12:30:00Z
```

The assignment sample for `ACC-1001` uses:

```text
currency = CAD
openedDate = 2021-03-15
availableBalance = 1250.75
ledgerBalance = 1300.75
timestamp = 2026-04-08T10:30:00Z
```

The current unit test is valid, but a fixture-aligned test would better demonstrate agreement with the provided expected output.

2. **Add update propagation test**  
   The assignment expects latest balance updates to be reflected. Add a test that sends a second balance update and verifies a second enriched output.

3. **Add ordering test**  
   Test both orders:

```text
Account first, then Balance
Balance first, then Account
```

Because input events arrive independently.

---

## 6. Current Readiness Assessment

### Baseline push

This commit is good as a baseline push because it proves:

```text
- Maven project compiles in CI
- Avro generation and dependencies are wired
- Kafka Streams topology is implemented for Part 1
- TopologyTestDriver test exists
- Project is no longer only documentation
```

### Final submission

Not ready to submit as fully complete until Part 2 is implemented.

The minimum final assignment must produce both:

```text
account.balance.enriched
customer.account.enriched
```

Current code only produces:

```text
account.balance.enriched
```

---

## 7. Main Blockers Before Final Submission

### Blocker 1 – Missing Customer + Accounts topology

Need to implement:

```text
input.customer
input.account
        ↓
customer.account.enriched
```

The problem is harder because:

```text
input.account is keyed by accountId
customer enrichment requires grouping by customerId
```

Expected approach:

```text
Account KTable keyed by accountId
  -> group/re-key by customerId
  -> aggregate accounts per customer
  -> join with Customer KTable
  -> produce customer.account.enriched keyed by customerId
```

### Blocker 2 – Missing EnrichedCustomerAccount mapper

Need mapper from:

```text
Customer + aggregated account collection
```

to:

```text
ENRICHED_CUSTOMER_ACCOUNT
```

The output should include:

```text
customerId
firstName
lastName
email
accounts[]
```

Each account item should include:

```text
accountId
accountType
currency
openedDate
```

No balance is shown in the provided enriched customer sample.

### Blocker 3 – Missing one-to-many tests

Need tests for:

```text
CUST-001 owns ACC-1001 and ACC-1002
CUST-002 owns ACC-2001
account update propagates to customer output
account before customer ordering
```

### Blocker 4 – Visual docs are nested incorrectly

The visual docs should live here:

```text
docs/architecture-visual-design.md
docs/diagrams/*.puml
```

They should not live under:

```text
docs/sdlc2-java-kafka-streams-avro-example_visual_design_docs/...
```

---

## 8. Recommended Next Commit Sequence

### Commit 1 – Clean visual docs

Move visual design docs into the correct location.

```bash
mkdir -p docs/diagrams

cp docs/sdlc2-java-kafka-streams-avro-example_visual_design_docs/sdlc2-java-kafka-streams-avro-example/docs/architecture-visual-design.md docs/

cp docs/sdlc2-java-kafka-streams-avro-example_visual_design_docs/sdlc2-java-kafka-streams-avro-example/docs/diagrams/* docs/diagrams/

rm -rf docs/sdlc2-java-kafka-streams-avro-example_visual_design_docs

git add -A docs
git commit -m "docs: organize visual architecture documentation"
```

### Commit 2 – Update README status

Update README so it no longer says there is no Java implementation.

Suggested section:

```md
## Current Implementation Status

Implemented:
- Account + Balance enrichment using an inner KTable-KTable join
- Avro-generated classes
- AccountBalanceMapper
- TopologyTestDriver unit test for the first vertical slice
- GitHub Actions Java CI

Pending:
- Customer + Accounts one-to-many aggregation
- EnrichedCustomerAccount mapper
- Additional update propagation tests
- Optional local Kafka runtime smoke test
```

Commit:

```bash
git add README.md CURRENT_PROJECT_STATUS.md HISTORY.md
git commit -m "docs: update implementation status after account balance slice"
```

### Commit 3 – Harden Account + Balance tests

Add tests for:

```text
- fixture-aligned ACC-1001 values
- balance update propagation
- balance before account ordering
```

Commit:

```bash
git add src/test/java
git commit -m "test: add account balance update propagation coverage"
```

### Commit 4 – Implement Customer + Accounts

This is the important final assignment commit.

Commit:

```bash
git add pom.xml src/main/java src/test/java
git commit -m "feat: implement customer account aggregation topology"
```

---

## 9. Builder Agent Prompt – Part 2 Implementation

Use this prompt for the next coding agent.

```md
# Builder Task: Implement Customer + Accounts One-to-Many Aggregation

Repository:
sdlc2-java-kafka-streams-avro-example

Current status:
The Account + Balance vertical slice is implemented and tested. Do not break it.

Goal:
Implement Part 2 of the assignment: Customer + Accounts one-to-many aggregation.

Requirements:
- Use generated Avro classes from src/main/avro.
- Add topic constants:
  - input.customer
  - customer.account.enriched
- Read input.customer as KTable keyed by customerId.
- Read input.account as KTable keyed by accountId.
- Re-key/group accounts by customerId.
- Aggregate accounts into a deterministic collection per customer.
- Join customers with the aggregated account collection.
- Produce customer.account.enriched keyed by customerId.
- Add mapper for Customer + Accounts -> ENRICHED_CUSTOMER_ACCOUNT.
- Add TopologyTestDriver test:
  - CUST-001 has ACC-1001 and ACC-1002
  - output has Jane Doe customer fields
  - output has two accounts
  - account IDs are ACC-1001 and ACC-1002
- Add update propagation test if time allows.
- Keep existing Account + Balance tests passing.
- Do not modify unrelated SDLC2 docs.
- Do not rename existing topics.
- Do not use KStream-KStream windowed join for this requirement.
- Run `mvn clean test -DskipITs`.

Return:
1. Files changed
2. Design choices
3. Test command and result
4. Any blockers
```

---

## 10. Reviewer Agent Prompt – After Part 2

Use this after the builder agent implements Part 2.

```md
# Reviewer Task: Review Customer + Accounts Aggregation

Review the new Customer + Accounts implementation.

Check:
1. Is input.customer read as KTable keyed by customerId?
2. Is input.account read as KTable keyed by accountId?
3. Are accounts regrouped by customerId?
4. Does aggregation support multiple accounts per customer?
5. Is output keyed by customerId?
6. Does output match ENRICHED_CUSTOMER_ACCOUNT schema?
7. Does CUST-001 produce two accounts?
8. Does CUST-002 produce one account?
9. Are account updates reflected in customer output?
10. Does mvn clean test -DskipITs pass?
11. Are existing Account + Balance tests still green?
12. Did the code avoid unrelated doc/folder changes?

Return:
- Pass/warning/fail table
- Critical issues
- Suggested fixes
- Final submission readiness
```

---

## 11. Suggested Part 2 Design

There are multiple possible designs. Use the simplest implementation that passes the assignment and tests.

### Conceptual topology

```text
input.customer
  KTable<customerId, Customer>
        \
         join
          \
           customer.account.enriched

input.account
  KTable<accountId, Account>
        ↓
  group by customerId
        ↓
  aggregate account list per customer
        /
       /
```

### Important design note

Aggregation should be deterministic. Internally, consider storing accounts in a map keyed by `accountId`, then emit a sorted list.

Reason:

```text
- Prevent duplicate accounts
- Support account updates
- Keep output deterministic for tests
```

If the current Avro output schema expects an array/list only and does not support a map-like internal state, define a helper aggregate class if needed. Keep it simple and explain the decision.

### Output shape

Use the expected sample shape:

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

---

## 12. Minimum Final Acceptance Criteria

Before final submission, the repo should have:

```text
1. mvn clean test -DskipITs passes locally
2. GitHub Actions Java CI passes
3. Account + Balance topology implemented
4. Customer + Accounts topology implemented
5. TopologyTestDriver test for Account + Balance
6. TopologyTestDriver test for Customer + Accounts
7. Sample data and expected output documented
8. README current status accurate
9. Visual docs in clean docs/diagrams location
10. No nested ZIP extraction folders
11. No unrelated resume/private/recruiter artifacts
```

---

## 13. Suggested Final Submission Language

Only use this after Part 2 is implemented and CI is green:

```text
The repository contains a Java/Kafka Streams/Avro implementation for the Customer, Account, and Balance aggregation assignment. It includes Avro schemas, Kafka topic contracts, an Account + Balance KTable-KTable enrichment, Customer + Accounts one-to-many aggregation, TopologyTestDriver tests, local runtime scaffolding, and visual architecture documentation.
```

If time runs out before Part 2:

```text
The repository currently includes a working Account + Balance enrichment vertical slice with Avro-generated classes, Kafka Streams KTable-KTable join, mapper, TopologyTestDriver test, and passing CI. The Customer + Accounts one-to-many aggregation is documented as the remaining implementation target.
```

---

## 14. Do Not Spend Time On This Yet

Do not prioritize:

```text
- More SDLC2 documentation
- More AI-agent workflow design
- UI polish
- Complex runtime integration
- Over-engineering the aggregation framework
- Adding unrelated frameworks
```

Until Part 2 is implemented, the highest-value work is:

```text
Customer + Accounts aggregation
Customer + Accounts tests
README status cleanup
Visual docs folder cleanup
```

---

## 15. Final Reviewer Summary

This is a strong first step. The project now contains a real, tested Kafka Streams vertical slice. The code is not yet final-assignment complete, but it is moving in the correct direction.

The next agent should focus on **completing the assignment**, not expanding the process artifacts.

Priority order:

```text
1. Clean visual docs folder
2. Update README status
3. Add Account + Balance update test
4. Implement Customer + Accounts aggregation
5. Add Customer + Accounts tests
6. Run Maven tests
7. Confirm GitHub Actions green
8. Prepare final email/submission
```
