# TopologyTestDriver Notes

## Purpose

`TopologyTestDriver` allows the Kafka Streams topology to be tested without running a real Kafka broker.

## Test Shape

```text
TestInputTopic -> TopologyTestDriver -> TestOutputTopic
```

## Good Uses

- Join logic
- Aggregation logic
- Update propagation
- Output record shape
- Edge cases such as ordering and missing records

## Not Covered

- Real Kafka broker connectivity
- Real Schema Registry connectivity
- Docker runtime behavior
- Consumer group rebalancing
- Real topic configuration

These are covered by integration tests.
