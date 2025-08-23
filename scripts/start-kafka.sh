#!/bin/bash

# Start Kafka cluster with KRaft
echo "Starting Kafka cluster with KRaft..."

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    echo "Error: Docker is not running. Please start Docker Desktop first."
    exit 1
fi

# Start the cluster
docker-compose up -d

# Wait for services to be ready
echo "Waiting for Kafka brokers to be ready..."
sleep 30

# Check if all brokers are running
RUNNING_CONTAINERS=$(docker-compose ps --services --filter "status=running" | wc -l)
TOTAL_SERVICES=$(docker-compose config --services | wc -l)

if [ "$RUNNING_CONTAINERS" -eq "$TOTAL_SERVICES" ]; then
    echo "✅ Kafka cluster started successfully!"
    echo "📊 Kafka UI available at: http://localhost:8081"
    echo "🔌 Kafka brokers available at:"
    echo "   - localhost:9092 (kafka-1)"
    echo "   - localhost:9093 (kafka-2)" 
    echo "   - localhost:9094 (kafka-3)"
else
    echo "⚠️  Some services may not have started correctly. Check with:"
    echo "   docker-compose ps"
fi

# Show running containers
echo ""
echo "Running containers:"
docker-compose ps