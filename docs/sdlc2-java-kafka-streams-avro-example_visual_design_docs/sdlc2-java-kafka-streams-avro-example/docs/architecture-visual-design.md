# Architecture Visual Design

Project: `sdlc2-java-kafka-streams-avro-example`

This document captures the visual specification for the Java Kafka Streams Avro example. It is intended for human review and for a VS Code PlantUML workflow.

The document explains:

- the business requirement
- the domain model
- the Kafka topic contracts
- the stream-processing topology
- the testing strategy
- the local runtime architecture
- the optional role-based AI support workflow

The main deliverable remains the working Java/Kafka Streams implementation. These diagrams are supporting design evidence.

---

## 1. Design Summary

The system consumes three independently arriving event types:

| Entity | Input Topic | Key | Avro Record |
|---|---|---|---|
| Customer | `input.customer` | `customerId` | `BIAN_CUSTOMER` |
| Account | `input.account` | `accountId` | `BIAN_ACCOUNT` |
| Balance | `input.account.balance` | `accountId` | `BIAN_BALANCE` |

The application produces two enriched output views:

| Output Topic | Key | Purpose |
|---|---|---|
| `account.balance.enriched` | `accountId` | Account enriched with current balance |
| `customer.account.enriched` | `customerId` | Customer enriched with all owned accounts |

Core design decisions:

1. Use `KTable` for current-state processing.
2. Join Account and Balance by `accountId`.
3. Re-key/group Account by `customerId` for the one-to-many Customer-to-Accounts view.
4. Use `TopologyTestDriver` for fast topology unit tests without Kafka.
5. Use local Kafka/Schema Registry only for integration/runtime validation.

---

## 2. Diagram Usage in VS Code

These diagrams are written in PlantUML.

Recommended VS Code usage:

1. Install the PlantUML extension.
2. Open this Markdown file or one of the `.puml` files under `docs/diagrams/`.
3. Use the PlantUML preview command.
4. Optionally export diagrams as PNG/SVG for the final report.

A copy of each diagram is also available as a standalone `.puml` file.

---

## 3. Business Context Diagram

Purpose: show the business problem at a high level.

```plantuml
@startuml business-context
left to right direction
skinparam componentStyle rectangle
skinparam shadowing false

actor "Upstream\nCustomer Source" as CustomerSource
actor "Upstream\nAccount Source" as AccountSource
actor "Upstream\nBalance Source" as BalanceSource

queue "input.customer\nkey = customerId\nvalue = BIAN_CUSTOMER" as InputCustomer
queue "input.account\nkey = accountId\nvalue = BIAN_ACCOUNT" as InputAccount
queue "input.account.balance\nkey = accountId\nvalue = BIAN_BALANCE" as InputBalance

component "Kafka Streams Application\nBanking Enrichment Topology" as StreamsApp

queue "account.balance.enriched\nkey = accountId\nvalue = ENRICHED_ACCOUNT_BALANCE" as OutputAccountBalance
queue "customer.account.enriched\nkey = customerId\nvalue = ENRICHED_CUSTOMER_ACCOUNT" as OutputCustomerAccount

actor "Downstream\nAccount Consumers" as AccountConsumers
actor "Downstream\nCustomer Consumers" as CustomerConsumers

CustomerSource --> InputCustomer
AccountSource --> InputAccount
BalanceSource --> InputBalance

InputCustomer --> StreamsApp
InputAccount --> StreamsApp
InputBalance --> StreamsApp

StreamsApp --> OutputAccountBalance
StreamsApp --> OutputCustomerAccount

OutputAccountBalance --> AccountConsumers
OutputCustomerAccount --> CustomerConsumers

note bottom of StreamsApp
Events arrive independently.
The topology maintains stateful views
and emits enriched records for downstream systems.
end note
@enduml
```

Standalone file: [`docs/diagrams/01-business-context.puml`](diagrams/01-business-context.puml)

---

## 4. Domain Model Diagram

Purpose: show the Avro record relationships and the difference between source records and enriched records.

```plantuml
@startuml domain-model
skinparam classAttributeIconSize 0
skinparam shadowing false
hide methods

class BIAN_CUSTOMER {
  +customerId: string
  +firstName: string
  +lastName: string
  +email: string
}

class BIAN_ACCOUNT {
  +accountId: string
  +customerId: string
  +accountType: AccountType
  +currency: string
  +openedDate: string
}

class BIAN_BALANCE {
  +accountId: string
  +availableBalance: double
  +ledgerBalance: double
  +asOfTimestamp: string
}

enum AccountType {
  CHECKING
  SAVINGS
  CREDIT
}

class ENRICHED_ACCOUNT_BALANCE {
  +accountId: string
  +customerId: string
  +accountType: AccountType
  +currency: string
  +openedDate: string
  +balance: AccountBalance
}

class AccountBalance {
  +availableBalance: double
  +ledgerBalance: double
  +asOfTimestamp: string
}

class ENRICHED_CUSTOMER_ACCOUNT {
  +customerId: string
  +firstName: string
  +lastName: string
  +email: string
  +accounts: CustomerAccount[]
}

class CustomerAccount {
  +accountId: string
  +accountType: CustomerAccountType
  +currency: string
  +openedDate: string
}

enum CustomerAccountType {
  CHECKING
  SAVINGS
  CREDIT
}

BIAN_CUSTOMER "1" o-- "0..*" BIAN_ACCOUNT : owns
BIAN_ACCOUNT "1" o-- "0..1" BIAN_BALANCE : has current balance
BIAN_ACCOUNT --> AccountType
ENRICHED_ACCOUNT_BALANCE *-- AccountBalance
ENRICHED_CUSTOMER_ACCOUNT *-- "0..*" CustomerAccount
CustomerAccount --> CustomerAccountType

note right of BIAN_ACCOUNT
Input account is keyed by accountId.
For customer enrichment, it must be grouped by customerId.
end note
@enduml
```

Standalone file: [`docs/diagrams/02-domain-model.puml`](diagrams/02-domain-model.puml)

---

## 5. Kafka Topic Contract Diagram

Purpose: show the topic contract, key choice, and schema contract in one place.

```plantuml
@startuml kafka-topic-contracts
left to right direction
skinparam componentStyle rectangle
skinparam shadowing false

package "Input Topics" {
  queue "input.customer\nKey: customerId\nValue: BIAN_CUSTOMER" as TCustomer
  queue "input.account\nKey: accountId\nValue: BIAN_ACCOUNT" as TAccount
  queue "input.account.balance\nKey: accountId\nValue: BIAN_BALANCE" as TBalance
}

package "Kafka Streams State" {
  database "customersTable\nKTable<customerId, Customer>" as CustomersTable
  database "accountsTable\nKTable<accountId, Account>" as AccountsTable
  database "balancesTable\nKTable<accountId, Balance>" as BalancesTable
  database "accountsByCustomer\nKTable<customerId, AccountCollection>" as AccountsByCustomer
}

package "Output Topics" {
  queue "account.balance.enriched\nKey: accountId\nValue: ENRICHED_ACCOUNT_BALANCE" as TEnrichedAccountBalance
  queue "customer.account.enriched\nKey: customerId\nValue: ENRICHED_CUSTOMER_ACCOUNT" as TEnrichedCustomerAccount
}

TCustomer --> CustomersTable
TAccount --> AccountsTable
TBalance --> BalancesTable

AccountsTable --> TEnrichedAccountBalance : join with balancesTable
BalancesTable --> TEnrichedAccountBalance : join with accountsTable

AccountsTable --> AccountsByCustomer : groupBy customerId
CustomersTable --> TEnrichedCustomerAccount : join with accountsByCustomer
AccountsByCustomer --> TEnrichedCustomerAccount

note bottom of AccountsByCustomer
The repartition/grouping step is required because
accounts are keyed by accountId, but the customer view
is keyed by customerId.
end note
@enduml
```

Standalone file: [`docs/diagrams/03-kafka-topic-contracts.puml`](diagrams/03-kafka-topic-contracts.puml)

---

## 6. Part 1: Account + Balance Join

Purpose: show the simpler enrichment flow.

```plantuml
@startuml account-balance-enrichment
left to right direction
skinparam componentStyle rectangle
skinparam shadowing false

queue "input.account\nkey = accountId" as AccountTopic
queue "input.account.balance\nkey = accountId" as BalanceTopic

database "accounts\nKTable<String, BIAN_ACCOUNT>" as AccountsTable
database "balances\nKTable<String, BIAN_BALANCE>" as BalancesTable

component "Inner KTable-KTable Join\njoin key = accountId" as Join
component "EnrichmentMapper\nAccount + Balance\n-> ENRICHED_ACCOUNT_BALANCE" as Mapper
queue "account.balance.enriched\nkey = accountId" as OutputTopic

AccountTopic --> AccountsTable
BalanceTopic --> BalancesTable
AccountsTable --> Join
BalancesTable --> Join
Join --> Mapper
Mapper --> OutputTopic

note bottom of Join
Inner join means output is emitted only
when both Account and Balance exist.
Later updates on either side produce
a new enriched account record.
end note
@enduml
```

Standalone file: [`docs/diagrams/04-account-balance-enrichment.puml`](diagrams/04-account-balance-enrichment.puml)

### Design notes

- This should be implemented first.
- It is the first vertical slice proving Avro generation, SerDes, KTable joins, and `TopologyTestDriver` tests.
- Use `accountId` as the output key.
- The output record embeds the current balance as a nested object.

---

## 7. Part 2: Customer + Accounts One-to-Many Aggregation

Purpose: show the harder part: one customer can own multiple accounts.

```plantuml
@startuml customer-account-aggregation
left to right direction
skinparam componentStyle rectangle
skinparam shadowing false

queue "input.customer\nkey = customerId" as CustomerTopic
queue "input.account\nkey = accountId" as AccountTopic

database "customers\nKTable<customerId, BIAN_CUSTOMER>" as CustomersTable
database "accounts\nKTable<accountId, BIAN_ACCOUNT>" as AccountsTable

component "groupBy((accountId, account) -> customerId)" as GroupByCustomer
queue "Internal repartition topic\nkey = customerId" as RepartitionTopic
component "aggregate accounts\nadd/update/remove by accountId" as AggregateAccounts
database "accountsByCustomer\nKTable<customerId, AccountCollection>" as AccountsByCustomer

component "Join customer + account collection\nkey = customerId" as CustomerJoin
component "EnrichmentMapper\nCustomer + AccountCollection\n-> ENRICHED_CUSTOMER_ACCOUNT" as Mapper
queue "customer.account.enriched\nkey = customerId" as OutputTopic

CustomerTopic --> CustomersTable
AccountTopic --> AccountsTable
AccountsTable --> GroupByCustomer
GroupByCustomer --> RepartitionTopic
RepartitionTopic --> AggregateAccounts
AggregateAccounts --> AccountsByCustomer
CustomersTable --> CustomerJoin
AccountsByCustomer --> CustomerJoin
CustomerJoin --> Mapper
Mapper --> OutputTopic

note bottom of GroupByCustomer
This is the critical design step.
Input account records arrive keyed by accountId,
but customer enrichment requires customerId.
end note

note bottom of AggregateAccounts
Recommended internal aggregate:
Map<accountId, CustomerAccount>
Then emit a deterministic sorted list.
end note
@enduml
```

Standalone file: [`docs/diagrams/05-customer-account-aggregation.puml`](diagrams/05-customer-account-aggregation.puml)

### Design notes

- Use the account table as the source of truth for account state.
- Re-key or group accounts by `customerId`.
- Aggregate accounts into an internal collection keyed by `accountId`.
- Emit a sorted list for deterministic tests.
- Account updates must propagate to the customer enriched output.

---

## 8. Sample Processing Sequence

Purpose: show how sample input records move through the system.

```plantuml
@startuml sample-processing-sequence
skinparam shadowing false
autonumber

actor "SampleDataProducer" as Producer
participant "input.customer" as CustomerTopic
participant "input.account" as AccountTopic
participant "input.account.balance" as BalanceTopic
participant "Kafka Streams\nTopology" as Streams
participant "account.balance.enriched" as AccountBalanceOutput
participant "customer.account.enriched" as CustomerAccountOutput

Producer -> CustomerTopic : key=CUST-001\nBIAN_CUSTOMER Jane Doe
Producer -> AccountTopic : key=ACC-1001\nBIAN_ACCOUNT customerId=CUST-001
Producer -> AccountTopic : key=ACC-1002\nBIAN_ACCOUNT customerId=CUST-001
Producer -> BalanceTopic : key=ACC-1001\nBIAN_BALANCE
Producer -> BalanceTopic : key=ACC-1002\nBIAN_BALANCE

CustomerTopic -> Streams : materialize customers KTable
AccountTopic -> Streams : materialize accounts KTable
BalanceTopic -> Streams : materialize balances KTable

Streams -> AccountBalanceOutput : key=ACC-1001\nENRICHED_ACCOUNT_BALANCE
Streams -> AccountBalanceOutput : key=ACC-1002\nENRICHED_ACCOUNT_BALANCE
Streams -> CustomerAccountOutput : key=CUST-001\nENRICHED_CUSTOMER_ACCOUNT\naccounts=[ACC-1001, ACC-1002]

note right of Streams
The exact number of intermediate customer outputs
can vary depending on arrival order and join type.
Tests should assert the final state per key.
end note
@enduml
```

Standalone file: [`docs/diagrams/06-sample-processing-sequence.puml`](diagrams/06-sample-processing-sequence.puml)

---

## 9. Testing Strategy Diagram

Purpose: distinguish unit testing from integration/runtime validation.

```plantuml
@startuml testing-strategy
left to right direction
skinparam componentStyle rectangle
skinparam shadowing false

package "Fast Unit Tests" {
  component "JUnit 5" as JUnit
  component "TopologyTestDriver" as TestDriver
  queue "TestInputTopic\ninput.customer" as TestInputCustomer
  queue "TestInputTopic\ninput.account" as TestInputAccount
  queue "TestInputTopic\ninput.account.balance" as TestInputBalance
  component "BankingTopology" as Topology
  queue "TestOutputTopic\naccount.balance.enriched" as TestOutputAB
  queue "TestOutputTopic\ncustomer.account.enriched" as TestOutputCA
}

package "Runtime / Integration Validation" {
  component "Docker Compose" as Docker
  component "Kafka Broker" as Kafka
  component "Schema Registry" as SchemaRegistry
  component "SampleDataProducer" as Producer
  component "Kafka Streams App" as App
  component "OutputVerifierConsumer" as Consumer
}

JUnit --> TestDriver
TestInputCustomer --> TestDriver
TestInputAccount --> TestDriver
TestInputBalance --> TestDriver
TestDriver --> Topology
Topology --> TestOutputAB
Topology --> TestOutputCA

Docker --> Kafka
Docker --> SchemaRegistry
Producer --> Kafka
Kafka --> App
App --> Kafka
Kafka --> Consumer

note bottom of TestDriver
No real Kafka broker.
No Docker.
Fast and deterministic.
Use for topology logic.
end note

note bottom of Docker
Real broker/runtime path.
Use to validate producers, consumers,
Avro serializers, topics, and app startup.
end note
@enduml
```

Standalone file: [`docs/diagrams/07-testing-strategy.puml`](diagrams/07-testing-strategy.puml)

---

## 10. Local Runtime Architecture

Purpose: show the local development environment and runtime components.

```plantuml
@startuml local-runtime-architecture
left to right direction
skinparam componentStyle rectangle
skinparam shadowing false

actor "Developer" as Dev
component "VS Code" as VSCode
component "Maven" as Maven
component "GitHub Copilot\noptional support" as Copilot

package "Local Machine" {
  component "Java 17" as Java
  component "Kafka Streams App" as App
  component "SampleDataProducer" as Producer
  component "OutputVerifierConsumer" as Consumer
}

package "Docker Compose" {
  component "Kafka / Confluent Broker" as Kafka
  component "Schema Registry" as SchemaRegistry
}

folder "src/main/avro\ncanonical schemas" as AvroSchemas
folder "sample-data\nJSON fixtures" as Fixtures
folder "expected-output\nGolden fixtures" as Expected

Dev --> VSCode
VSCode --> Maven
VSCode --> Copilot
Maven --> Java
Maven --> AvroSchemas : generate Avro classes

Producer --> Fixtures
Producer --> Kafka : publish Avro records
App --> Kafka : consume input topics
App --> Kafka : publish enriched topics
Consumer --> Kafka : read output topics
Consumer --> Expected : compare results
Kafka --> SchemaRegistry : schema ids / compatibility

note bottom of AvroSchemas
src/main/avro is the build source of truth.
schemas/ can remain as documentation copy.
end note
@enduml
```

Standalone file: [`docs/diagrams/08-local-runtime-architecture.puml`](diagrams/08-local-runtime-architecture.puml)

---

## 11. Optional AI Role Workflow

Purpose: capture the controlled role-based development workflow without making it the main project story.

```plantuml
@startuml ai-role-workflow
left to right direction
skinparam componentStyle rectangle
skinparam shadowing false

actor "Pablo\nEngineering Owner" as Pablo
component "Planner Agent" as Planner
component "Builder Agent" as Builder
component "Tester Agent" as Tester
component "Reviewer Agent" as Reviewer
component "Documenter Agent" as Documenter
component "Git Commit" as Commit

Pablo --> Planner : define small task
Planner --> Builder : implementation scope
Builder --> Tester : code ready for tests
Tester --> Reviewer : tests and findings
Reviewer --> Pablo : review comments / risks
Pablo --> Documenter : update docs when design stabilizes
Pablo --> Commit : approve and commit

note bottom
Agents are workflow aids only.
The deliverable remains the working Java/Kafka Streams solution.
end note
@enduml
```

Standalone file: [`docs/diagrams/09-ai-role-workflow.puml`](diagrams/09-ai-role-workflow.puml)

---

## 12. Implementation Milestones

Recommended sequence:

1. Confirm Maven build and Avro class generation.
2. Implement Account + Balance enrichment.
3. Add one passing `TopologyTestDriver` unit test.
4. Add update propagation tests for Account + Balance.
5. Implement Customer + Accounts aggregation.
6. Add one-to-many aggregation tests.
7. Add local runtime validation with Docker Compose.
8. Update final report and README.

---

## 13. Acceptance Checklist

### Account + Balance

- [ ] `input.account` is consumed as a table keyed by `accountId`.
- [ ] `input.account.balance` is consumed as a table keyed by `accountId`.
- [ ] Account and Balance are joined by `accountId`.
- [ ] Output is written to `account.balance.enriched`.
- [ ] Output value is `ENRICHED_ACCOUNT_BALANCE`.
- [ ] Balance updates emit updated enriched account records.

### Customer + Accounts

- [ ] `input.customer` is consumed as a table keyed by `customerId`.
- [ ] `input.account` is grouped/re-keyed by `customerId`.
- [ ] Accounts are aggregated per customer.
- [ ] Output is written to `customer.account.enriched`.
- [ ] Output value is `ENRICHED_CUSTOMER_ACCOUNT`.
- [ ] Account updates propagate to the customer output.
- [ ] Multiple accounts per customer are handled deterministically.

### Testing

- [ ] Unit tests run with `mvn clean test` without Docker.
- [ ] `TopologyTestDriver` tests cover the main topology behavior.
- [ ] Integration/runtime validation is separate from unit tests.
- [ ] Expected outputs are documented and deterministic.

---

## 14. Review Notes for the Code Reviewer

Review the implementation against these design rules:

1. Prefer `KTable` over windowed `KStream-KStream` joins for current-state enrichment.
2. Keep topic names centralized.
3. Keep `src/main/avro` as the canonical schema source.
4. Avoid hardcoding sample data inside topology code.
5. Keep mapping logic separate from topology construction.
6. Make tests deterministic by checking final state per key where intermediate emissions are possible.
7. Keep SDLC2 documentation useful but secondary to the Java project.
