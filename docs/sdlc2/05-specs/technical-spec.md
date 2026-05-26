# Technical Specification

## Language and Build

```text
Java 17+
Maven
```

## Libraries

```text
Kafka Streams
Kafka Streams Test Utils
Confluent Avro Serializer
Apache Avro
Jackson
JUnit 5
AssertJ
```

## Runtime

Local development uses Docker Compose with Kafka and Schema Registry.

## State Model

```text
KTable<String, BIAN_CUSTOMER> customersById
KTable<String, BIAN_ACCOUNT> accountsById
KTable<String, BIAN_BALANCE> balancesByAccountId
KTable<String, ENRICHED_ACCOUNT_BALANCE> enrichedAccountBalanceByAccountId
KTable<String, ENRICHED_CUSTOMER_ACCOUNT> enrichedCustomerAccountByCustomerId
```

## Internal Processing

- Read input topics as KTables.
- Join account and balance by `accountId`.
- Group accounts by `customerId`.
- Aggregate accounts into a stable list or map-backed list.
- Join customer with account aggregate by `customerId`.
- Write output KTables as streams.
