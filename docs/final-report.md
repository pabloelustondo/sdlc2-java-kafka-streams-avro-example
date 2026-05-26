# Final Report Draft

## Project Summary

This project implements a Kafka Streams solution for a Customer, Account, and Balance aggregation use case. The application consumes Avro-encoded records from independent input topics, maintains stateful views, and produces enriched output topics for downstream consumers.

## Business Requirement

Downstream systems need business-ready views:

- Accounts enriched with their latest balance.
- Customers enriched with all accounts they own.

The source data arrives independently across Customer, Account, and Balance topics. The enrichment application centralizes the join and aggregation logic so downstream systems do not duplicate it.

## Technical Approach

The solution uses Kafka Streams KTables because the problem is state-oriented. Account, Balance, and Customer are entity views that must reflect the latest known values.

### Account + Balance

`input.account` and `input.account.balance` are both keyed by `accountId`, allowing a direct KTable-KTable join. The output is written to `account.balance.enriched`.

### Customer + Accounts

`input.account` is keyed by `accountId`, but customer enrichment requires grouping by `customerId`. The solution re-groups accounts by `customerId`, aggregates the accounts into a list, and joins that account-list table with the customer table. The output is written to `customer.account.enriched`.

## Testing

The project uses two test levels:

1. `TopologyTestDriver` unit tests for fast validation of joins and aggregation logic.
2. Local Kafka integration testing through Docker Compose to verify real topic, producer, consumer, Avro, and Schema Registry behavior.

## Relevant Prior Experience

In a previous production project, I designed a metadata-driven Kafka file ingestion framework after observing that developers were repeatedly writing custom Kafka listeners and parser logic for each file type. The framework moved file structure and processing rules into declarative metadata, allowing new ingestion flows to be onboarded primarily through configuration rather than custom code.

Conceptually, that framework followed an Avro-like contract model: schemas defined structure, metadata expressed processing behavior, and the runtime engine enforced parsing and validation consistently. This experience maps directly to the current project’s use of Avro schemas, Kafka topics, and structured stream processing.

## Design Tradeoffs

- KTables were selected over windowed KStream joins because the requirement is to maintain current enriched views.
- An inner join is recommended for Account + Balance enrichment if the output schema requires a non-null nested balance.
- Customer + Accounts aggregation should preserve deterministic account ordering for stable tests.
- Integration testing is useful because unit tests do not validate real broker configuration, Schema Registry, or Avro serializer/deserializer setup.

## Conclusion

The solution demonstrates Kafka Streams stateful processing, Avro-based event contracts, one-to-many aggregation, update propagation, and a practical testing strategy suitable for enterprise event-streaming systems.
