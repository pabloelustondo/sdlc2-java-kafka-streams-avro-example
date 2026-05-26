# ChatGPT Prompts

## Progress Handoff Prompt

```text
I am working on the repository sdlc2-java-kafka-streams-avro-example. Read this context: docs/sdlc2/04-planning/next-agent-handoff.md. Help me continue from my current VS Code state. Keep the repo public-safe and focus on Java Kafka Streams, Avro, TopologyTestDriver, and local Kafka integration.
```

## Debug Prompt

```text
Here is my Kafka Streams topology and failing TopologyTestDriver test. Identify whether the issue is serialization, topic naming, KTable join timing, repartitioning, aggregation state, or expected-output assumptions.
```

## Final Report Prompt

```text
Review docs/final-report.md and improve it for a Java Lead Kafka role. Keep it factual, concise, and focused on KTables, Avro contracts, one-to-many aggregation, testing strategy, and production readiness.
```
