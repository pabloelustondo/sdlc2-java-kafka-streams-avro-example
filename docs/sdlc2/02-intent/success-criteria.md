# Success Criteria

## Functional Criteria

- Consume Customer, Account, and Balance records from the required input topics.
- Use Avro schemas for input and output records.
- Produce account-balance enriched records keyed by `accountId`.
- Produce customer-account enriched records keyed by `customerId`.
- Support one customer owning multiple accounts.
- Reflect account and balance updates in output topics.

## Technical Criteria

- Use Kafka Streams.
- Use KTables for current-state views.
- Use `TopologyTestDriver` for unit tests.
- Provide a local Kafka runtime path through Docker Compose or equivalent.
- Keep code portable across Apache Kafka, Confluent Platform, and compatible brokers.

## Documentation Criteria

- Explain business problem.
- Explain topology.
- Explain testing strategy.
- Explain how to run locally.
- Keep public repository neutral and free of private job context.
