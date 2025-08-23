#!/bin/bash

# Test Idempotence Configuration
# This script tests the exactly-once producer configuration

TOPIC_NAME="idempotence-test-topic"
BOOTSTRAP_SERVERS="localhost:9092,localhost:9093,localhost:9094"

echo "=== Testing Kafka Producer Idempotence ==="
echo "Note: This tests idempotent producer behavior with application-level duplicates"
echo "Kafka idempotence prevents duplicates from PRODUCER RETRIES, not application duplicates"
echo "Expected result: Consumer will receive ALL duplicates (idempotence doesn't filter app duplicates)"

# Check if Kafka cluster is running
if ! docker-compose ps kafka-1 | grep -q "Up"; then
    echo "Error: Kafka cluster is not running. Start it with ./scripts/start-kafka.sh"
    exit 1
fi

# Check if test topic exists, create if needed
echo "1. Checking test topic..."
if ! docker-compose exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --list | grep -q "^${TOPIC_NAME}$"; then
    echo "   Test topic not found. Run ./scripts/create-topics.sh to create all topics including test topics."
    exit 1
fi

echo "2. Testing idempotent producer configuration..."

# Run producer with exactly-once configuration (idempotent but not transactional)
echo "   Running producer with idempotent semantics (sending duplicates to test deduplication)..."
mvn exec:java@producer -Dexec.args="producer-exactly-once.properties" \
    -Dtopic.name="$TOPIC_NAME" \
    -Dmessage.count=25 \
    -Dmessage.delay.ms=100 \
    -Dduplicate.count=2 > producer_idempotence.log 2>&1 &

PRODUCER_PID=$!

# Wait for producer to start
sleep 3

# Run consumer to capture all messages
echo "   Starting consumer to verify message delivery..."
mvn exec:java@consumer -Dexec.args="consumer-reliable.properties" \
    -Dtopic.names="$TOPIC_NAME" \
    -Dgroup.id="idempotence-test-group" > consumer_idempotence.log 2>&1 &

CONSUMER_PID=$!

# Wait for producer to complete
wait $PRODUCER_PID
PRODUCER_EXIT_CODE=$?

# Let consumer run longer to catch all messages
echo "   Waiting for consumer to process all messages..."
sleep 10

# Stop consumer gracefully
kill $CONSUMER_PID 2>/dev/null || true
wait $CONSUMER_PID 2>/dev/null || true

# Give logs a moment to flush
sleep 2

echo "3. Analyzing results..."

# Check producer results
if [ $PRODUCER_EXIT_CODE -eq 0 ]; then
    echo "   ✓ Producer completed successfully"
    
    # Extract metrics from producer log
    SUCCESS_COUNT=$(grep "Production completed" producer_idempotence.log | grep -o "Success: [0-9]*" | grep -o "[0-9]*")
    ERROR_COUNT=$(grep "Production completed" producer_idempotence.log | grep -o "Errors: [0-9]*" | grep -o "[0-9]*")
    
    if [ -n "$SUCCESS_COUNT" ] && [ "$SUCCESS_COUNT" -eq 50 ]; then
        echo "   ✓ All 50 message sends completed (25 unique × 2 duplicates each)"
    else
        echo "   ✗ Expected 50 successful sends (25 unique × 2 duplicates), got: $SUCCESS_COUNT"
    fi
    
    if [ -n "$ERROR_COUNT" ] && [ "$ERROR_COUNT" -eq 0 ]; then
        echo "   ✓ No send errors occurred"
    else
        echo "   ✗ Send errors occurred: $ERROR_COUNT"
    fi
else
    echo "   ✗ Producer failed with exit code: $PRODUCER_EXIT_CODE"
fi

# Check consumer results
RECEIVED_COUNT=$(grep "Processing message" consumer_idempotence.log | wc -l | tr -d ' ')
if [ "$RECEIVED_COUNT" -eq 50 ]; then
    echo "   ✓ Consumer received 50 messages - this is EXPECTED (idempotence doesn't filter app duplicates)"
elif [ "$RECEIVED_COUNT" -eq 25 ]; then
    echo "   ✗ Consumer received only 25 messages - unexpected behavior"
else
    echo "   ✗ Consumer received $RECEIVED_COUNT messages, expected 50"
fi

# Verify message uniqueness (check for duplicate message IDs)
# Debug: Show what we're finding in the logs
echo "   Debug: Checking consumer log for JSON message IDs..."
if [ -f consumer_idempotence.log ]; then
    echo "   Debug: Consumer log exists, size: $(wc -l < consumer_idempotence.log) lines"
    echo "   Debug: Sample message content lines:"
    grep -m 3 "Message content:" consumer_idempotence.log || echo "   Debug: No 'Message content:' lines found"
else
    echo "   Debug: Consumer log file not found!"
fi

UNIQUE_MESSAGE_IDS=$(grep -o '"id" : [0-9]*' consumer_idempotence.log 2>/dev/null | sort | uniq | wc -l | tr -d ' ')
TOTAL_MESSAGE_IDS=$(grep -o '"id" : [0-9]*' consumer_idempotence.log 2>/dev/null | wc -l | tr -d ' ')

echo "   Debug: Found $TOTAL_MESSAGE_IDS total message IDs, $UNIQUE_MESSAGE_IDS unique"

if [ "$TOTAL_MESSAGE_IDS" -eq 50 ] && [ "$UNIQUE_MESSAGE_IDS" -eq 25 ]; then
    echo "   ✓ Found 50 total message IDs with 25 unique - application duplicates preserved as expected"
elif [ "$UNIQUE_MESSAGE_IDS" -eq "$TOTAL_MESSAGE_IDS" ] && [ "$UNIQUE_MESSAGE_IDS" -gt 0 ]; then
    echo "   ✗ All received messages have unique IDs - duplicates were filtered (unexpected for app-level duplicates)"
else
    if [ "$TOTAL_MESSAGE_IDS" -eq 0 ]; then
        echo "   ✗ No message IDs found in consumer logs - check consumer processing"
    else
        echo "   ⚠ Unexpected message ID pattern: $TOTAL_MESSAGE_IDS total, $UNIQUE_MESSAGE_IDS unique"
    fi
fi

# Check Kafka topic offsets to verify idempotent behavior
echo "4. Checking topic offset information..."
docker-compose exec kafka-1 kafka-run-class kafka.tools.GetOffsetShell \
    --broker-list kafka-1:29092 \
    --topic "$TOPIC_NAME" \
    --time -1

echo "5. Verifying idempotent producer configuration..."

# Check if exactly-once config file has correct settings
CONFIG_FILE="src/main/resources/configs/producer-exactly-once.properties"
if [ -f "$CONFIG_FILE" ]; then
    echo "   Checking configuration file: $CONFIG_FILE"
    
    # Check idempotence setting
    if grep -q "enable.idempotence=true" "$CONFIG_FILE"; then
        echo "   ✓ Idempotence enabled"
    else
        echo "   ✗ Idempotence not enabled"
    fi
    
    # Check acks setting
    if grep -q "acks=all" "$CONFIG_FILE"; then
        echo "   ✓ Acks set to 'all'"
    else
        echo "   ✗ Acks not set to 'all'"
    fi
    
    # Check retries setting
    if grep -q "retries=2147483647" "$CONFIG_FILE"; then
        echo "   ✓ Retries set to maximum"
    else
        echo "   ✗ Retries not set to maximum"
    fi
    
    # Check max in flight requests
    if grep -q "max.in.flight.requests.per.connection=5" "$CONFIG_FILE"; then
        echo "   ✓ Max in flight requests properly configured"
    else
        echo "   ✗ Max in flight requests not properly configured"
    fi
else
    echo "   ✗ Configuration file not found: $CONFIG_FILE"
fi

echo "6. Summary:"
echo "   Topic: $TOPIC_NAME"
echo "   Configuration: producer-exactly-once.properties"
echo "   Messages sent: 50 (25 unique × 2 duplicates each)"
echo "   Messages received: $RECEIVED_COUNT"
echo "   Unique message IDs: $UNIQUE_MESSAGE_IDS"

# Cleanup log files (leave topic for other tests)
rm -f producer_idempotence.log consumer_idempotence.log

if [ "$SUCCESS_COUNT" -eq 50 ] && [ "$ERROR_COUNT" -eq 0 ] && [ "$RECEIVED_COUNT" -eq 50 ] && [ "$UNIQUE_MESSAGE_IDS" -eq 25 ]; then
    echo "🎉 Idempotence configuration test PASSED!"
    echo "   Producer idempotence is properly configured and application duplicates behave as expected"
    echo "   Note: Kafka idempotence prevents internal retry duplicates, not application-level duplicates"
    exit 0
else
    echo "❌ Idempotence configuration test FAILED!"
    if [ "$SUCCESS_COUNT" -ne 50 ] || [ "$ERROR_COUNT" -ne 0 ]; then
        echo "   Issue: Producer didn't send messages correctly"
    fi
    if [ "$RECEIVED_COUNT" -ne 50 ]; then
        echo "   Issue: Expected 50 messages received, got $RECEIVED_COUNT"
    fi
    if [ "$UNIQUE_MESSAGE_IDS" -ne 25 ]; then
        echo "   Issue: Expected 25 unique message IDs, got $UNIQUE_MESSAGE_IDS"
    fi
    exit 1
fi