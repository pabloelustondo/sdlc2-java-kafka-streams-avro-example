#!/usr/bin/env bash
set -euo pipefail

BROKER_CONTAINER="${BROKER_CONTAINER:-sdlc2-kafka-broker}"
BOOTSTRAP="${BOOTSTRAP:-localhost:9092}"

echo "This script uses kafka-console-consumer. Avro payloads may appear as binary unless a proper Avro consumer is implemented."
echo

echo "Consuming account.balance.enriched keys and values from beginning:"
docker exec -it "${BROKER_CONTAINER}" kafka-console-consumer   --bootstrap-server "${BOOTSTRAP}"   --topic account.balance.enriched   --from-beginning   --property print.key=true   --property key.separator=" | "   --timeout-ms 5000 || true

echo
echo "Consuming customer.account.enriched keys and values from beginning:"
docker exec -it "${BROKER_CONTAINER}" kafka-console-consumer   --bootstrap-server "${BOOTSTRAP}"   --topic customer.account.enriched   --from-beginning   --property print.key=true   --property key.separator=" | "   --timeout-ms 5000 || true
