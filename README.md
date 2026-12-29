# Kafka POC - Producer/Consumer Application

A configurable Java application for testing Kafka producer and consumer patterns with a multi-broker KRaft cluster.

## Features

- ✅ Multi-broker Kafka cluster (3 brokers) with KRaft (no Zookeeper)
- ✅ Configurable producer with various performance profiles
- ✅ Configurable consumer with different consumption patterns
- ✅ Multiple configuration scenarios (default, high-throughput, low-latency, etc.)
- ✅ Docker Compose for easy cluster management
- ✅ Kafka UI for monitoring and management
- ✅ Utility scripts for common operations

## Quick Start

### Prerequisites

- Java 25
- Maven 3.9+
- Docker with the Compose plugin (v2.20 or newer)

### Local development only

The brokers and Kafbat UI use plaintext and are published only on IPv4 loopback. Use synthetic data because the consumer logs message contents. Do not expose these services publicly.

The broker image has moved from Confluent Platform 7.6 to 8.4. For existing data, back it up and follow the [Confluent upgrade guide](https://docs.confluent.io/platform/current/installation/upgrade.html) before starting. To try a fresh cluster without modifying old volumes, use a new Compose project name, for example `export COMPOSE_PROJECT_NAME=kafka-poc-v8`. Stop the previous cluster first to free its ports.

### 1. Start Kafka Cluster

```bash
./scripts/start-kafka.sh
```

This will start:
- 3 Kafka brokers (ports 9092, 9093, 9094)
- Kafka UI at http://localhost:8081

### 2. Create Topics

```bash
./scripts/create-topics.sh
```

### 3. Run Producer

```bash
# Default configuration
./scripts/run-producer.sh

# High throughput configuration
./scripts/run-producer.sh producer-high-throughput.properties

# Low latency configuration
./scripts/run-producer.sh producer-low-latency.properties
```

### 4. Run Consumer

```bash
# Default configuration (in another terminal)
./scripts/run-consumer.sh

# Manual commit configuration
./scripts/run-consumer.sh consumer-manual-commit.properties

# Batch processing configuration
./scripts/run-consumer.sh consumer-batch.properties
```

## Configuration Profiles

### Producer Configurations

| Configuration | Description | Use Case |
|---------------|-------------|----------|
| `producer-default.properties` | Balanced settings with reliability | General testing |
| `producer-high-throughput.properties` | Optimized for maximum throughput | Load testing |
| `producer-low-latency.properties` | Optimized for minimal latency | Real-time applications |

### Consumer Configurations

| Configuration | Description | Use Case |
|---------------|-------------|----------|
| `consumer-default.properties` | Auto-commit with balanced settings | General consumption |
| `consumer-manual-commit.properties` | Manual offset management | Precise control |
| `consumer-batch.properties` | Large fetch sizes for batch processing | High-volume processing |

## Project Structure

```
kafka-poc/
├── src/main/java/com/example/kafka/
│   ├── producer/
│   │   └── KafkaProducerApp.java
│   ├── consumer/
│   │   └── KafkaConsumerApp.java
│   └── util/
│       └── ConfigLoader.java
├── src/main/resources/
│   ├── configs/                    # Configuration files
│   └── logback.xml                 # Logging configuration
├── scripts/                        # Utility scripts
├── docker-compose.yml              # Kafka cluster definition
└── pom.xml                        # Maven dependencies
```

## Available Scripts

| Script | Description |
|--------|-------------|
| `./scripts/start-kafka.sh` | Start Kafka cluster |
| `./scripts/stop-kafka.sh` | Stop Kafka cluster |
| `./scripts/create-topics.sh` | Create test topics |
| `./scripts/run-producer.sh [config]` | Run producer with config |
| `./scripts/run-consumer.sh [config]` | Run consumer with config |
| `./scripts/reset-cluster.sh` | Reset cluster (stop, clean data, start) |

## Testing Scenarios

### Basic Producer-Consumer Flow

```bash
# Terminal 1: Start cluster and create topics
./scripts/start-kafka.sh
./scripts/create-topics.sh

# Terminal 2: Start consumer
./scripts/run-consumer.sh

# Terminal 3: Start producer
./scripts/run-producer.sh
```

### High Throughput Testing

```bash
# Consumer with batch processing
./scripts/run-consumer.sh consumer-batch.properties

# Producer with high throughput
./scripts/run-producer.sh producer-high-throughput.properties
```

### Manual Offset Management

```bash
# Consumer with manual commits
./scripts/run-consumer.sh consumer-manual-commit.properties
```

### Multiple Consumer Groups

```bash
# Terminal 1: Consumer group 1
./scripts/run-consumer.sh

# Terminal 2: Consumer group 2 (modify group.id in config)
./scripts/run-consumer.sh consumer-manual-commit.properties
```

## Configuration Parameters

### Producer Settings

| Parameter | Description | Default |
|-----------|-------------|---------|
| `bootstrap.servers` | Kafka broker addresses | `localhost:9092,localhost:9093,localhost:9094` |
| `topic.name` | Topic to produce to | `test-topic` |
| `message.count` | Number of messages to send | `100` |
| `message.delay.ms` | Delay between messages | `1000` |
| `message.format` | Message format (json/text) | `json` |
| `acks` | Acknowledgment level | `all` |
| `batch.size` | Batch size in bytes | `16384` |
| `linger.ms` | Batching delay | `5` |
| `compression.type` | Compression algorithm | `none` |

### Consumer Settings

| Parameter | Description | Default |
|-----------|-------------|---------|
| `bootstrap.servers` | Kafka broker addresses | `localhost:9092,localhost:9093,localhost:9094` |
| `topic.names` | Topics to consume (comma-separated) | `test-topic` |
| `group.id` | Consumer group ID | `kafka-poc-consumer-group` |
| `auto.offset.reset` | Offset reset strategy | `earliest` |
| `enable.auto.commit` | Enable automatic offset commits | `true` |
| `max.poll.records` | Max records per poll | `500` |
| `poll.timeout.ms` | Poll timeout | `1000` |

## Monitoring

### Kafka UI
Access the web-based Kafka UI at: http://localhost:8081

Features:
- Topic management
- Consumer group monitoring
- Message browsing
- Broker status
- Performance metrics

### JMX Metrics
Kafbat reads JMX metrics from each broker on port 9997 inside the Compose network. JMX ports are not published on the host.

### Application Logs
Both producer and consumer applications provide detailed logging:
- Message processing statistics
- Throughput metrics
- Error reporting
- Configuration details

## Testing Different Scenarios

### Broker Failure Simulation

```bash
# Stop one broker
docker compose stop kafka-2

# Observe producer/consumer behavior
# Restart broker
docker compose start kafka-2
```

### Performance Testing

```bash
# High throughput test
./scripts/run-producer.sh producer-high-throughput.properties

# Monitor in Kafka UI: http://localhost:8081
# Check application logs for throughput metrics
```

### Partition Testing

```bash
# Create topic with multiple partitions (done automatically by create-topics.sh)
# Run multiple consumers with same group.id
# Observe partition assignment
```

## Cleanup

```bash
# Stop cluster (keeps data)
./scripts/stop-kafka.sh

# Reset cluster (removes all data)
./scripts/reset-cluster.sh

# Remove Docker volumes manually
docker compose down -v
```

## Customization

### Adding New Configurations

1. Create new properties file in `src/main/resources/configs/`
2. Configure Kafka client and application properties
3. Use with `./scripts/run-producer.sh your-config.properties`

### Custom Message Processing

Modify the `processCustomLogic()` method in `KafkaConsumerApp.java` to add:
- Database operations
- External API calls
- Message transformation
- Custom error handling

### JVM system properties

Override Kafka client or application settings with Maven arguments. For example, run the following after compiling the project.
```bash
mvn exec:java@producer -Dtopic.name=my-topic -Dmessage.count=1000
```

## Troubleshooting

### Common Issues

1. **Port conflicts**: Ensure ports 9092-9094 and 8081 are available
2. **Docker not running**: Start the Docker daemon before running scripts
3. **Java version**: Ensure Java 25 is installed and active
4. **Maven not found**: Install Maven 3.9+

### Debug Mode

Enable debug logging by modifying `logback.xml`:
```xml
<logger name="com.example.kafka" level="DEBUG"/>
```

### Performance Issues

- Check Docker resource allocation (CPU, Memory)
- Monitor JMX metrics
- Adjust batch sizes and timeouts in configuration files

## Development

### Building

```bash
mvn clean compile
```

### Testing

```bash
mvn clean verify
```

Docker must be running. Testcontainers starts disposable Kafka brokers. See [CONTRIBUTING.md](CONTRIBUTING.md) for the audit and lint commands.

### Running from IDE

Main classes:
- Producer: `com.example.kafka.producer.KafkaProducerApp`
- Consumer: `com.example.kafka.consumer.KafkaConsumerApp`

Program arguments: `config-file.properties`
