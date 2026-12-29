#!/bin/bash
set -euo pipefail

# Run Kafka Producer with specified configuration
CONFIG_FILE="producer-default.properties"

if [ $# -gt 0 ]; then
    CONFIG_FILE="$1"
fi

echo "Starting Kafka Producer with config: $CONFIG_FILE"

# Check if project is compiled
if [ ! -d "target/classes" ]; then
    echo "Project not compiled. Running maven compile..."
    mvn compile
fi

# Run the producer
mvn exec:java@producer -Dexec.args="$CONFIG_FILE"
