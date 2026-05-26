# Kafka Streams Learning Notes

## Key Concepts

| Concept | Meaning |
|---|---|
| KStream | Event stream; each record is an event |
| KTable | Continuously updated table/view keyed by record key |
| GlobalKTable | Fully replicated table on each instance |
| Repartition | Data reshuffle caused by changing key |
| State Store | Local durable state used by Kafka Streams |
| Changelog Topic | Kafka topic backing a state store |

## Assignment-Specific Lesson

This assignment is mostly a KTable problem because Customer, Account, and Balance represent current entity state.
