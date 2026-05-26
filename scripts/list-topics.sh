#!/usr/bin/env bash
set -euo pipefail

BROKER_CONTAINER="${BROKER_CONTAINER:-sdlc2-kafka-broker}"
BOOTSTRAP="${BOOTSTRAP:-localhost:9092}"

docker exec "${BROKER_CONTAINER}" kafka-topics   --bootstrap-server "${BOOTSTRAP}"   --list
