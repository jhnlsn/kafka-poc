#!/bin/bash

echo "Testing Kafka POC..."
echo "1. Testing Producer (5 messages)..."

# Run producer with few messages for quick test
mvn exec:java@producer -Dexec.args="producer-default.properties" -Dmessage.count=5 -Dmessage.delay.ms=500 &
PRODUCER_PID=$!

# Wait a moment, then run consumer
sleep 2
echo "2. Testing Consumer (will run for 10 seconds)..."
mvn exec:java@consumer -Dexec.args="consumer-default.properties" &
CONSUMER_PID=$!

# Let consumer run for 10 seconds
sleep 10
kill $CONSUMER_PID 2>/dev/null || true
wait $CONSUMER_PID 2>/dev/null || true

# Wait for producer to finish
wait $PRODUCER_PID

echo "3. Quick test completed!"
echo "Check Kafka UI at http://localhost:8081 for more details"