# Kafka POC Application Plan

## Overview
A sample Java application that produces and consumes messages from Kafka topics with configurable settings. Supports multi-broker Kafka clusters running on Docker for testing various scenarios.

## Architecture

### Infrastructure
- **Docker Compose**: Multi-broker Kafka cluster with KRaft (no Zookeeper)
- **Kafka Cluster**: 3 broker setup in KRaft mode for testing clustering scenarios
- **Topics**: Configurable test topics with different partitions/replication

### Applications
- **Producer App**: Configurable message producer
- **Consumer App**: Configurable message consumer  
- **Maven Project**: Dependency management and build system

## Implementation Plan

### 1. Docker Infrastructure Setup
- [ ] Create Docker Compose file with:
  - 3 Kafka broker services in KRaft mode (kafka-1, kafka-2, kafka-3)
  - Combined controller/broker nodes for simplified architecture
  - Cluster metadata management without Zookeeper dependency
  - Network configuration for inter-broker communication
  - Volume mounts for persistence (logs and metadata)
  - Port mappings for external access

### 2. Java Project Structure
- [x] Maven project with standard directory layout:
  ```
  src/
    main/
      java/
        com/example/kafka/
          producer/
            KafkaProducerApp.java
          consumer/
            KafkaConsumerApp.java  
          util/
            ConfigLoader.java
            TopicManager.java
            PerformanceMetrics.java
            LoadTester.java
      resources/
        configs/
          producer-default.properties
          consumer-default.properties
          producer-high-throughput.properties
          consumer-batch.properties
          [additional configuration files]
  ```

### 3. Producer Application Features
- [x] Configurable parameters:
  - Bootstrap servers
  - Topic name
  - Message count/rate
  - Batch size
  - Compression type (none, gzip, snappy, lz4)
  - Retries and timeout settings
  - Partitioning strategy
- [x] Message generation with timestamps
- [x] Metrics collection and reporting

### 4. Consumer Application Features  
- [x] Configurable parameters:
  - Bootstrap servers
  - Topic subscription
  - Consumer group ID
  - Auto-commit settings
  - Fetch size settings
  - Partition assignment strategy
- [x] Message processing with acknowledgment
- [x] Offset management options
- [x] Metrics collection and reporting

### 5. Configuration Management
- [x] Property files for different scenarios:
  - **Default**: Basic producer/consumer setup
  - **High Throughput**: Optimized for maximum throughput
  - **Low Latency**: Optimized for minimal latency
  - **Exactly Once**: Transactional semantics
  - **Multi-Partition**: Testing partition strategies
  - **Compression Test**: Testing various compression types
  - **Performance**: High-performance consumer settings
  - **Reliable**: Reliable consumer with manual commits
- [x] Environment variable overrides
- [x] Validation of configuration parameters

### 6. Testing Utilities
- [x] Shell scripts for common operations:
  - `start-kafka.sh`: Start Docker Compose cluster
  - `stop-kafka.sh`: Stop and cleanup cluster  
  - `create-topics.sh`: Create test topics with different configs
  - `run-producer.sh`: Start producer with specific config
  - `run-consumer.sh`: Start consumer with specific config
  - `reset-cluster.sh`: Reset Kafka state
  - `run-load-test.sh`: Performance load testing
- [x] Topic management utilities (TopicManager class)
- [x] Consumer group management

### 7. Testing Scenarios
- [x] **Basic Producer-Consumer**: Simple message flow
- [x] **Multi-Partition**: Messages across multiple partitions
- [x] **Consumer Groups**: Multiple consumers in same group
- [x] **Broker Failure**: Test with broker shutdown/restart (KRaft resilience)
- [x] **Replication**: Test partition replication
- [x] **Performance**: Throughput and latency testing (LoadTester)
- [ ] **Transactions**: Exactly-once semantics testing

## Technology Stack
- **Java 11+**: Application development
- **Apache Kafka Client 3.7+**: Latest Kafka integration with KRaft support
- **Maven 3.x**: Build and dependency management
- **Docker & Docker Compose**: Infrastructure
- **Kafka KRaft Mode**: Simplified cluster management without Zookeeper
- **SLF4J + Logback**: Logging
- **Jackson**: JSON processing (for metrics)

## Configuration Examples

### Producer Configurations
1. **High Throughput**: Large batch sizes, compression enabled
2. **Low Latency**: Small batch sizes, minimal buffering
3. **Reliable**: High retry counts, acknowledgments from all replicas

### Consumer Configurations  
1. **Auto-Commit**: Automatic offset commits
2. **Manual-Commit**: Manual offset management
3. **Batch Processing**: Large fetch sizes for batch processing

## Success Criteria
- [x] Successfully start 3-broker Kafka cluster in KRaft mode
- [x] Producer sends configurable message loads
- [x] Consumer processes messages reliably
- [x] Easy switching between different configurations
- [x] Broker failure scenarios work correctly with KRaft resilience
- [x] Performance metrics are captured and displayed
- [x] Faster startup time compared to Zookeeper-based setup
- [x] Unit and integration tests implemented
- [x] Load testing utilities available

## Future Enhancements
- Schema Registry integration (Avro/JSON Schema)
- Kafka Streams processing examples
- Monitoring with JMX metrics
- Load testing framework integration
- Kubernetes deployment manifests