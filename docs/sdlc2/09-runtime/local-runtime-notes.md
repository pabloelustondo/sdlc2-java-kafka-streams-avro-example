# Local Runtime Notes

## Runtime Choice

This starter uses a Confluent Platform Docker Compose setup with Kafka and Schema Registry because the assignment uses Avro-encoded events.

## Commands

Start:

```bash
docker compose up -d
```

Stop:

```bash
docker compose down
```

Reset:

```bash
bash scripts/reset-local-kafka.sh
```
