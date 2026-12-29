#!/bin/bash
set -euo pipefail

# Stop Kafka cluster
echo "Stopping Kafka cluster..."

# Stop and remove containers
docker compose down

echo "✅ Kafka cluster stopped successfully!"

# Optionally remove volumes (uncomment if you want to clear all data)
# echo "Removing persistent volumes..."
# docker compose down -v
# echo "✅ Volumes removed!"

echo ""
echo "To remove all data including volumes, run:"
echo "  docker compose down -v"
