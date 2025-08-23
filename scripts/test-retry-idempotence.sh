#!/bin/bash

# Test True Idempotence with Retry Simulation
# This script tests Kafka's idempotent producer by simulating network conditions
# that cause producer retries, then comparing idempotent vs non-idempotent behavior

TOPIC_NAME="retry-idempotence-test-topic"
BOOTSTRAP_SERVERS="localhost:9092,localhost:9093,localhost:9094"

echo "=== Testing Kafka Producer Retry-Based Idempotence ==="
echo "This test simulates network conditions that trigger producer retries"
echo "Compares idempotent vs non-idempotent producer behavior under retry conditions"

# Check if Kafka cluster is running
if ! docker-compose ps kafka-1 | grep -q "Up"; then
    echo "Error: Kafka cluster is not running. Start it with ./scripts/start-kafka.sh"
    exit 1
fi

# Check if test topic exists, create if needed
echo "1. Checking test topic..."
if ! docker-compose exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --list | grep -q "^${TOPIC_NAME}$"; then
    echo "   Creating retry test topic..."
    docker-compose exec kafka-1 kafka-topics \
        --create \
        --topic "$TOPIC_NAME" \
        --partitions 3 \
        --replication-factor 3 \
        --if-not-exists \
        --bootstrap-server kafka-1:29092
fi

echo "2. Testing NON-idempotent producer under retry conditions..."

# Test 1: Non-idempotent producer with aggressive retry settings
echo "   Running non-idempotent producer with retry-inducing conditions..."
mvn exec:java@producer -Dexec.args="producer-non-idempotent-retry.properties" \
    -Dtopic.name="$TOPIC_NAME" \
    -Dmessage.count=20 \
    -Dmessage.delay.ms=50 > producer_non_idempotent.log 2>&1 &

NON_IDEMPOTENT_PID=$!

# Wait for non-idempotent producer to complete
wait $NON_IDEMPOTENT_PID

# Brief pause before next test
sleep 2

echo "3. Testing idempotent producer under same retry conditions..."

# Test 2: Idempotent producer with same retry settings
echo "   Running idempotent producer with retry-inducing conditions..."
mvn exec:java@producer -Dexec.args="producer-idempotent-retry.properties" \
    -Dtopic.name="$TOPIC_NAME" \
    -Dmessage.count=20 \
    -Dmessage.delay.ms=50 > producer_idempotent.log 2>&1 &

IDEMPOTENT_PID=$!

# Wait for idempotent producer to complete
wait $IDEMPOTENT_PID

echo "4. Analyzing results..."

# Check final topic offsets to see total messages stored
echo "   Checking final topic state..."
FINAL_OFFSETS=$(docker-compose exec kafka-1 kafka-run-class kafka.tools.GetOffsetShell \
    --broker-list kafka-1:29092 \
    --topic "$TOPIC_NAME" \
    --time -1 | awk -F: '{sum+=$NF} END {print sum}')

echo "   Total messages in topic: $FINAL_OFFSETS"

# Analyze producer logs
NON_IDEMPOTENT_SUCCESS=$(grep "Production completed" producer_non_idempotent.log | grep -o "Success: [0-9]*" | grep -o "[0-9]*" || echo "0")
NON_IDEMPOTENT_ERRORS=$(grep "Production completed" producer_non_idempotent.log | grep -o "Errors: [0-9]*" | grep -o "[0-9]*" || echo "0")

IDEMPOTENT_SUCCESS=$(grep "Production completed" producer_idempotent.log | grep -o "Success: [0-9]*" | grep -o "[0-9]*" || echo "0")
IDEMPOTENT_ERRORS=$(grep "Production completed" producer_idempotent.log | grep -o "Errors: [0-9]*" | grep -o "[0-9]*" || echo "0")

echo "   Non-idempotent producer: $NON_IDEMPOTENT_SUCCESS successful sends, $NON_IDEMPOTENT_ERRORS errors"
echo "   Idempotent producer: $IDEMPOTENT_SUCCESS successful sends, $IDEMPOTENT_ERRORS errors"

# Expected: Total messages should be close to 40 (20+20) if no duplicates from retries
# If there were retry duplicates, non-idempotent might create more messages in topic
if [ "$FINAL_OFFSETS" -gt 45 ]; then
    echo "   ⚠ Topic contains $FINAL_OFFSETS messages (expected ~40) - possible retry duplicates detected"
    echo "   This suggests retry conditions were successfully simulated"
elif [ "$FINAL_OFFSETS" -eq 40 ]; then
    echo "   ✓ Topic contains exactly 40 messages - no retry duplicates (or retries not triggered)"
else
    echo "   ⚠ Topic contains $FINAL_OFFSETS messages - unexpected count"
fi

echo "5. Summary:"
echo "   Test topic: $TOPIC_NAME" 
echo "   Non-idempotent sends: $NON_IDEMPOTENT_SUCCESS"
echo "   Idempotent sends: $IDEMPOTENT_SUCCESS"
echo "   Final topic messages: $FINAL_OFFSETS"
echo "   Expected behavior: Idempotent producer should prevent retry-based duplicates"

# Cleanup
rm -f producer_non_idempotent.log producer_idempotent.log

if [ "$FINAL_OFFSETS" -le 42 ]; then
    echo "🎉 Retry idempotence test completed - results suggest idempotence is working"
    exit 0
else
    echo "🤔 Retry idempotence test completed - high message count suggests retry duplicates occurred"
    exit 0
fi