#!/usr/bin/env bash
set -euo pipefail

BROKER_CONTAINER="${BROKER_CONTAINER:-sdlc2-kafka-broker}"
BOOTSTRAP="${BOOTSTRAP:-localhost:9092}"
PARTITIONS="${PARTITIONS:-3}"
REPLICATION="${REPLICATION:-1}"

TOPICS=(
  "input.customer"
  "input.account"
  "input.account.balance"
  "account.balance.enriched"
  "customer.account.enriched"
)

for topic in "${TOPICS[@]}"; do
  echo "Creating topic: ${topic}"
  docker exec "${BROKER_CONTAINER}" kafka-topics     --bootstrap-server "${BOOTSTRAP}"     --create     --if-not-exists     --topic "${topic}"     --partitions "${PARTITIONS}"     --replication-factor "${REPLICATION}"
done

echo "Done."
