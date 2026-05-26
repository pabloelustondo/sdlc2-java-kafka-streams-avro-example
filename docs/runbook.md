# Local Runbook

## Prerequisites

```text
Java 17+
Maven
Docker Desktop
VS Code
```

## Build

```bash
mvn clean test
```

This should generate Avro classes from `src/main/avro` and run unit tests once tests are implemented.

## Start Local Kafka Runtime

```bash
docker compose up -d
```

Check containers:

```bash
docker compose ps
```

## Create Topics

```bash
bash scripts/create-topics.sh
```

## List Topics

```bash
bash scripts/list-topics.sh
```

## Consume Output Topics

```bash
bash scripts/consume-output-topics.sh
```

## Reset Local Runtime

```bash
bash scripts/reset-local-kafka.sh
```

## Expected Implementation Flow

1. Start Kafka and Schema Registry.
2. Create topics.
3. Run the Kafka Streams application.
4. Produce sample Customer, Account, and Balance records as Avro.
5. Consume the enriched output topics.
6. Compare output with expected fixtures.
