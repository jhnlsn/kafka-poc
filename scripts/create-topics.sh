#!/bin/bash
set -euo pipefail

# Create test topics
echo "Creating Kafka topics..."

# Default topics
TOPICS=(
    "test-topic:3:3"
    "high-throughput-topic:6:3"
    "low-latency-topic:1:3"
    "batch-processing-topic:3:3"
    "idempotence-test-topic:3:3"
)

# Check if Kafka is running
if [[ $(docker compose ps --status running --services kafka-1) != kafka-1 ]]; then
    echo "Error: Kafka cluster is not running. Start it with ./scripts/start-kafka.sh"
    exit 1
fi

for topic_config in "${TOPICS[@]}"; do
    IFS=':' read -r topic_name partitions replication <<< "$topic_config"
    
    echo "Creating topic: $topic_name (partitions: $partitions, replication: $replication)"
    
    docker compose exec -T kafka-1 kafka-topics \
        --create \
        --topic "$topic_name" \
        --partitions "$partitions" \
        --replication-factor "$replication" \
        --if-not-exists \
        --bootstrap-server kafka-1:29092
done

echo ""
echo "✅ Topics created! Listing all topics:"
docker compose exec -T kafka-1 kafka-topics \
    --list \
    --bootstrap-server kafka-1:29092

echo ""
echo "📝 Topic details:"
docker compose exec -T kafka-1 kafka-topics \
    --describe \
    --bootstrap-server kafka-1:29092
