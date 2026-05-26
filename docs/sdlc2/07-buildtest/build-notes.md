# Build Notes

## Maven Commands

```bash
mvn clean generate-sources
mvn clean test
mvn clean package
```

## Generated Avro Classes

Generated sources should appear under:

```text
target/generated-sources/avro
```

## Implementation TODO

Add Java source files under:

```text
src/main/java/com/pabloelustondo/sdlc2/kafka/streams/
```

Suggested classes:

```text
BankingStreamsApplication
config/KafkaConfig
constants/TopicNames
topology/BankingTopology
mapper/EnrichmentMapper
producer/SampleDataProducer
consumer/OutputVerifierConsumer
```
