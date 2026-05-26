# Avro POC Notes

## Goal

Confirm that `.avsc` schemas generate Java classes and can be serialized/deserialized through Kafka Avro Serdes.

## Checks

- `mvn generate-sources` creates classes under `target/generated-sources/avro`.
- Generated classes match expected namespaces.
- JSON fixtures can be mapped to generated classes.
- Output fixtures can be serialized using the output schemas.
