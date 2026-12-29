#!/bin/bash
set -euo pipefail

echo "Starting Kafka cluster with KRaft..."
docker compose up -d --wait --wait-timeout 120
docker compose ps
echo "Kafka UI available at http://localhost:8081"
echo "Kafka brokers available at localhost:9092, localhost:9093, localhost:9094"
