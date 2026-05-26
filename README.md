# SDLC2 Java Kafka Streams Avro Example

Customer, Account, and Balance Aggregation using Java, Kafka Streams, and Avro.

This repository is a public-safe starter project for a financial-services streaming example. It demonstrates how to analyze, design, implement, test, and document a Kafka Streams solution using the SDLC2 structure without making the SDLC2 folders dominate the Java project.

## Business Problem

The domain has three independently arriving event types:

```text
Customer
Account
Balance
```

Business rules:

- A customer can own multiple accounts.
- Each account has a balance.
- Customer, account, and balance events arrive independently.
- Downstream systems need enriched views instead of rebuilding joins themselves.

Required derived topics:

```text
account.balance.enriched   # account enriched with latest balance
customer.account.enriched  # customer enriched with owned accounts
```

## Core Technical Design

Use Kafka Streams `KTable` processing because the assignment is about current state and latest updates, not windowed event correlation.

```text
input.account + input.account.balance
  join by accountId
  -> account.balance.enriched

input.account
  group by customerId
  aggregate accounts into list
  join with input.customer
  -> customer.account.enriched
```

The harder part is the one-to-many customer/account relationship because accounts arrive keyed by `accountId`, while customer enrichment requires grouping by `customerId`.

## Repository Layout

```text
src/                  Java code, Avro schemas, resources
src/test/             Unit and integration test fixtures
docs/                 Human-readable technical documentation
docs/sdlc2/           SDLC2 evidence trail and planning notes
scripts/              Local Kafka helper scripts
schemas/              Copy of source Avro schema files for reference
sample-data/          Input and example output JSON files
expected-output/      Full expected output fixtures derived from sample data
```

## Start Here

1. Read `START_HERE.md`.
2. Review `PROJECT_MANIFEST.md`.
3. Review `docs/sdlc2/04-planning/next-agent-handoff.md` before the next AI-assisted session.
4. Open this folder in VS Code.
5. Start implementation from `docs/sdlc2/04-planning/implementation-plan.md`.

## Current State of This Starter Pack

This package contains:

- Assignment context and analysis.
- Public-safe SDLC2 documentation.
- Original schemas and sample data.
- Full expected-output fixtures generated from the sample data.
- Maven, Docker Compose, VS Code, and GitHub Actions starter files.
- Scripts for local Kafka topic creation and inspection.

It does **not** include the final Java Kafka Streams implementation yet. That should be developed in `src/main/java` and tested in `src/test/java`.

## Suggested Local Stack

```text
VS Code
Java 17+
Maven
Docker Desktop
Confluent Kafka + Schema Registry through docker-compose.yml
Kafka Streams TopologyTestDriver for unit tests
Optional Testcontainers for integration tests
```

## Public-Safe Scope

Keep this repository generic. Avoid including recruiter emails, candidate personal details, company-specific opportunity names, or unrelated resumes.
