#!/bin/bash

# Reset Kafka cluster (stop, clean data, start)
echo "Resetting Kafka cluster..."

# Stop the cluster
echo "1. Stopping cluster..."
docker-compose down

# Remove volumes to clear all data
echo "2. Removing persistent data..."
docker-compose down -v

# Start the cluster
echo "3. Starting fresh cluster..."
docker-compose up -d

# Wait for services to be ready
echo "4. Waiting for services to start..."
sleep 30

# Create topics
echo "5. Creating topics..."
./scripts/create-topics.sh

echo "✅ Kafka cluster reset complete!"
echo "📊 Kafka UI available at: http://localhost:8081"