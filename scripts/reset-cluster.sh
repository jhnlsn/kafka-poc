#!/bin/bash
set -euo pipefail

echo "Removing the local Kafka cluster and its data..."
docker compose down -v
./scripts/start-kafka.sh
./scripts/create-topics.sh
