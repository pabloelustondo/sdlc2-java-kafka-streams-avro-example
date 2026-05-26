# Consumer Lag Notes

## Local Use

Consumer lag is less important for this small assignment but useful to mention for production readiness.

## Production Interpretation

Consumer lag indicates how far a consumer group is behind the latest records in a topic. In a Kafka Streams application, persistent lag can indicate insufficient processing capacity, skewed partitions, slow external dependencies, or serialization errors.

## Local Command Placeholder

```bash
docker exec -it sdlc2-kafka-broker kafka-consumer-groups --bootstrap-server localhost:9092 --describe --all-groups
```
