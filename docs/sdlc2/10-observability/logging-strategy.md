# Logging Strategy

## Goals

- Make startup configuration visible.
- Log topic names and application id.
- Log high-level producer and consumer progress.
- Avoid logging sensitive data in real systems.

## Suggested Log Events

- Application start and stop.
- Topology description at startup.
- Sample producer record counts.
- Output verifier record counts.
- Error handler events for malformed or failed records.
