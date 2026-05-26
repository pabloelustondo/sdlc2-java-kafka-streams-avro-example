# Execution Plan

## Phase 1 — Repository Setup

- Create GitHub repository.
- Copy this starter pack into the repo.
- Commit initial structure.
- Verify Maven can generate Avro sources.

## Phase 2 — Topology Implementation

- Create constants for topic names.
- Configure Avro Serdes.
- Build Account + Balance KTable join.
- Build Customer + Accounts aggregation.
- Write outputs to target topics.

## Phase 3 — Unit Tests

- Implement `TopologyTestDriver` test setup.
- Load JSON fixtures.
- Convert fixtures to generated Avro classes.
- Pipe records into input topics.
- Assert output topic records.

## Phase 4 — Runtime Path

- Start Kafka and Schema Registry with Docker Compose.
- Create topics.
- Implement sample data producer.
- Implement output verifier consumer.
- Run end-to-end locally.

## Phase 5 — Final Report

- Update diagrams.
- Complete validation report.
- Document tradeoffs.
- Prepare final submission notes.
