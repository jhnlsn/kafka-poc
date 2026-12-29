#!/bin/bash
set -euo pipefail

# Run Kafka Consumer with specified configuration
CONFIG_FILE="consumer-default.properties"

if [ $# -gt 0 ]; then
    CONFIG_FILE="$1"
fi

echo "Starting Kafka Consumer with config: $CONFIG_FILE"

# Check if project is compiled
if [ ! -d "target/classes" ]; then
    echo "Project not compiled. Running maven compile..."
    mvn compile
fi

# Run the consumer
mvn exec:java@consumer -Dexec.args="$CONFIG_FILE"
