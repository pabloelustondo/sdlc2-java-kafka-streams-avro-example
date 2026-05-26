# Kafka Command Reference

## Create Topics

```bash
bash scripts/create-topics.sh
```

## List Topics

```bash
bash scripts/list-topics.sh
```

## Consume Outputs

```bash
bash scripts/consume-output-topics.sh
```

## Shell into Kafka Container

```bash
docker exec -it sdlc2-kafka-broker bash
```

## Describe a Topic

```bash
docker exec -it sdlc2-kafka-broker kafka-topics --bootstrap-server localhost:9092 --describe --topic input.account
```
