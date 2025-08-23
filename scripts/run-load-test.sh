#!/bin/bash

# Kafka Load Testing Script

BOOTSTRAP_SERVERS="localhost:9092,localhost:9093,localhost:9094"
TOPIC_NAME="load-test-topic"
THREADS=5
DURATION=30
MESSAGE_SIZE=1024
THROUGHPUT=1000

# Parse command line arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        --servers)
            BOOTSTRAP_SERVERS="$2"
            shift 2
            ;;
        --topic)
            TOPIC_NAME="$2"
            shift 2
            ;;
        --threads)
            THREADS="$2"
            shift 2
            ;;
        --duration)
            DURATION="$2"
            shift 2
            ;;
        --message-size)
            MESSAGE_SIZE="$2"
            shift 2
            ;;
        --throughput)
            THROUGHPUT="$2"
            shift 2
            ;;
        --export)
            EXPORT_FILE="$2"
            shift 2
            ;;
        -h|--help)
            echo "Usage: $0 [options]"
            echo "Options:"
            echo "  --servers <servers>     Bootstrap servers (default: localhost:9092,localhost:9093,localhost:9094)"
            echo "  --topic <topic>         Topic name (default: load-test-topic)"
            echo "  --threads <count>       Number of producer threads (default: 5)"
            echo "  --duration <seconds>    Test duration in seconds (default: 30)"
            echo "  --message-size <bytes>  Message size in bytes (default: 1024)"
            echo "  --throughput <msgs/sec> Target throughput, 0 for unlimited (default: 1000)"
            echo "  --export <file>         Export results to JSON file"
            echo "  -h, --help             Show this help message"
            exit 0
            ;;
        *)
            echo "Unknown option: $1"
            exit 1
            ;;
    esac
done

echo "=== Kafka Load Test Configuration ==="
echo "Bootstrap Servers: $BOOTSTRAP_SERVERS"
echo "Topic: $TOPIC_NAME"
echo "Threads: $THREADS"
echo "Duration: ${DURATION}s"
echo "Message Size: ${MESSAGE_SIZE} bytes"
echo "Target Throughput: $THROUGHPUT msgs/sec"
if [ -n "$EXPORT_FILE" ]; then
    echo "Export File: $EXPORT_FILE"
fi
echo "=================================="

# Check if topic exists, create if needed
echo "Checking if topic exists..."
if docker-compose exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --list | grep -q "^${TOPIC_NAME}$"; then
    echo "Topic '$TOPIC_NAME' exists"
else
    echo "Creating topic '$TOPIC_NAME'..."
    docker-compose exec kafka-1 kafka-topics \
        --create \
        --topic "$TOPIC_NAME" \
        --partitions 6 \
        --replication-factor 3 \
        --if-not-exists \
        --bootstrap-server kafka-1:29092
fi

echo "Starting load test..."

# Set up export file property
EXPORT_PROP=""
if [ -n "$EXPORT_FILE" ]; then
    EXPORT_PROP="-Dexport.file=$EXPORT_FILE"
fi

# Run the load test
mvn exec:java -Dexec.mainClass="com.example.kafka.util.LoadTester" \
    -Dexec.args="$BOOTSTRAP_SERVERS $TOPIC_NAME $THREADS $DURATION $MESSAGE_SIZE $THROUGHPUT" \
    $EXPORT_PROP

echo "Load test completed!"

if [ -n "$EXPORT_FILE" ]; then
    echo "Results saved to: $EXPORT_FILE"
fi