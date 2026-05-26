# Prior Experience: Metadata-Driven Kafka File Ingestion

## Summary

In a previous production project, I identified a recurring inefficiency in Kafka-based file ingestion. Developers were repeatedly creating custom Kafka listeners and writing similar parsing logic for each new file format. This increased delivery time and created inconsistent processing behavior across ingestion flows.

To solve the problem, I designed and implemented a metadata-driven ingestion framework. Instead of requiring custom parsing code for each file type, the framework allowed teams to describe file structure and processing rules declaratively through metadata. The runtime engine used the metadata to parse, validate, and process incoming files consistently.

## Why It Matters Here

This experience is relevant because the Kafka Streams assignment also uses schema-driven processing. Avro schemas define event contracts, and Kafka Streams uses those contracts to join and aggregate domain events.

## Avro-Like Pattern

| Metadata-Driven Ingestion Framework | Avro / Kafka Equivalent |
|---|---|
| Declarative file structure metadata | `.avsc` schema files |
| Field definitions and parsing rules | Typed Avro fields |
| Runtime validation and parsing | Avro serialization/deserialization |
| Reusable ingestion engine | Generic Kafka producer/consumer processing |
| Configuration-driven onboarding | Schema-driven event contracts |

## Production Impact

The framework moved Kafka file ingestion from repetitive custom development into a configuration-driven process. It reduced duplicated listener code, improved consistency, accelerated onboarding of new file structures, and was delivered into production.

## Suggested Interview Wording

> I previously designed and implemented an Avro-like, metadata-driven ingestion framework. The goal was to remove repeated Kafka listener and parser logic by externalizing file structure and processing rules into declarative metadata. That experience maps well to Avro-based Kafka systems because both approaches use explicit data contracts to make producers and consumers more consistent and maintainable.
