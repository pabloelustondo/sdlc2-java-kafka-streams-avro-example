# Validation Report

## Status

Pending implementation.

## Validation Checklist

| Item | Status | Notes |
|---|---|---|
| Avro schemas generate Java classes | Pending | Run `mvn generate-sources` |
| Account + Balance topology test passes | Pending | Implement topology test |
| Customer + Accounts topology test passes | Pending | Implement one-to-many aggregation test |
| Local Kafka starts | Pending | Run `docker compose up -d` |
| Topics are created | Pending | Run `scripts/create-topics.sh` |
| Sample producer works | Pending | Implement producer |
| Output verifier works | Pending | Implement consumer/verifier |
| Final output matches fixtures | Pending | Compare expected-output files |
