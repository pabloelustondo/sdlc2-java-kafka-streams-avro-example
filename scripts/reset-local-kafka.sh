#!/usr/bin/env bash
set -euo pipefail

docker compose down -v --remove-orphans
docker compose up -d

echo "Waiting for Kafka startup..."
sleep 15

bash scripts/create-topics.sh
