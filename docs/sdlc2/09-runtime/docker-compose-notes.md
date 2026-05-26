# Docker Compose Notes

## Services

| Service | Purpose | Port |
|---|---|---|
| `zookeeper` | Kafka metadata dependency for this local setup | `2181` |
| `kafka` | Local broker | `9092` |
| `schema-registry` | Avro schema registry | `8081` |

## Application Configuration

The application should use:

```text
bootstrap.servers=localhost:9092
schema.registry.url=http://localhost:8081
```
