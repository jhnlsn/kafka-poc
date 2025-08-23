package com.example.kafka.integration;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
class IdempotenceTest {
    private static final Logger logger = LoggerFactory.getLogger(IdempotenceTest.class);

    @Container
    static final KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"))
            .withExposedPorts(9093);

    @Test
    void testIdempotentProducerPreventsMessageDuplication() throws Exception {
        String topicName = "idempotence-test-topic";
        String testMessage = "idempotent-test-message";
        String messageKey = "test-key-1";

        // Create idempotent producer configuration
        Properties producerProps = createIdempotentProducerConfig();

        int messagesToSend = 10;
        Set<Long> receivedOffsets = new HashSet<>();
        Map<String, Integer> messageCount = new HashMap<>();

        // Send messages with idempotent producer
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)) {
            List<Future<RecordMetadata>> futures = new ArrayList<>();
            
            // Send the same message multiple times to test idempotence
            for (int i = 0; i < messagesToSend; i++) {
                ProducerRecord<String, String> record = new ProducerRecord<>(
                    topicName, messageKey, testMessage + "-" + i);
                
                Future<RecordMetadata> future = producer.send(record);
                futures.add(future);
                
                logger.debug("Sent message {}: {}", i, testMessage + "-" + i);
            }

            // Wait for all sends to complete and collect metadata
            for (Future<RecordMetadata> future : futures) {
                RecordMetadata metadata = future.get();
                receivedOffsets.add(metadata.offset());
                logger.debug("Message sent to partition {} offset {}", 
                           metadata.partition(), metadata.offset());
            }

            producer.flush();
        }

        // Verify all messages were sent successfully
        assertEquals(messagesToSend, receivedOffsets.size(), 
                    "All messages should have unique offsets when using idempotent producer");

        // Consume and verify messages
        Properties consumerProps = createConsumerConfig();
        
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {
            consumer.subscribe(Collections.singletonList(topicName));

            long endTime = System.currentTimeMillis() + 15000; // 15 seconds timeout
            int totalMessagesReceived = 0;

            while (totalMessagesReceived < messagesToSend && System.currentTimeMillis() < endTime) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                
                for (ConsumerRecord<String, String> record : records) {
                    String messageValue = record.value();
                    messageCount.put(messageValue, messageCount.getOrDefault(messageValue, 0) + 1);
                    totalMessagesReceived++;
                    
                    logger.debug("Received message: key={}, value={}, partition={}, offset={}", 
                               record.key(), record.value(), record.partition(), record.offset());
                }
            }

            // Verify we received all expected messages
            assertEquals(messagesToSend, totalMessagesReceived, 
                        "Should receive all sent messages");

            // Verify no message duplication occurred
            for (Map.Entry<String, Integer> entry : messageCount.entrySet()) {
                assertEquals(1, entry.getValue().intValue(), 
                           "Each message should be received exactly once. Message: " + entry.getKey());
            }
        }
    }

    @Test
    void testIdempotentProducerWithRetries() throws Exception {
        String topicName = "idempotence-retry-test-topic";
        String testMessage = "retry-test-message";

        // Create producer config with idempotence and retries
        Properties producerProps = createIdempotentProducerConfig();
        producerProps.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        producerProps.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120000);
        producerProps.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30000);

        List<RecordMetadata> sentMetadata = new ArrayList<>();
        
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)) {
            // Send multiple messages
            for (int i = 0; i < 5; i++) {
                ProducerRecord<String, String> record = new ProducerRecord<>(
                    topicName, "key-" + i, testMessage + "-" + i);
                
                RecordMetadata metadata = producer.send(record).get();
                sentMetadata.add(metadata);
                
                logger.debug("Sent message {} to partition {} offset {}", 
                           i, metadata.partition(), metadata.offset());
            }
        }

        // Verify all messages have sequential offsets (no gaps due to retries/duplicates)
        sentMetadata.sort(Comparator.comparing(RecordMetadata::offset));
        
        for (int i = 1; i < sentMetadata.size(); i++) {
            long prevOffset = sentMetadata.get(i - 1).offset();
            long currentOffset = sentMetadata.get(i).offset();
            
            // In the same partition, offsets should be sequential
            if (sentMetadata.get(i).partition() == sentMetadata.get(i - 1).partition()) {
                assertEquals(prevOffset + 1, currentOffset, 
                           "Offsets should be sequential in the same partition");
            }
        }
    }

    @Test
    void testNonIdempotentProducerForComparison() throws Exception {
        String topicName = "non-idempotent-test-topic";
        String testMessage = "non-idempotent-message";

        // Create NON-idempotent producer configuration
        Properties producerProps = createNonIdempotentProducerConfig();

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)) {
            // Send messages
            List<Future<RecordMetadata>> futures = new ArrayList<>();
            
            for (int i = 0; i < 5; i++) {
                ProducerRecord<String, String> record = new ProducerRecord<>(
                    topicName, "key", testMessage + "-" + i);
                futures.add(producer.send(record));
            }

            // Wait for completion
            for (Future<RecordMetadata> future : futures) {
                RecordMetadata metadata = future.get();
                logger.debug("Non-idempotent message sent to offset {}", metadata.offset());
            }
        }

        // Just verify the messages were sent (this is mainly for comparison)
        Properties consumerProps = createConsumerConfig();
        
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {
            consumer.subscribe(Collections.singletonList(topicName));
            
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(10));
            assertTrue(records.count() >= 5, "Should receive at least the sent messages");
        }
    }

    @Test
    void testIdempotentProducerConfiguration() {
        Properties producerProps = createIdempotentProducerConfig();
        
        // Test that idempotent producer requires specific configurations
        assertEquals("true", producerProps.get(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG).toString());
        assertEquals("all", producerProps.get(ProducerConfig.ACKS_CONFIG));
        
        // Max in flight requests should be <= 5 for idempotence
        int maxInFlight = Integer.parseInt(producerProps.get(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION).toString());
        assertTrue(maxInFlight <= 5, "Max in flight requests should be <= 5 for idempotent producer");
        
        // Retries should be > 0
        int retries = Integer.parseInt(producerProps.get(ProducerConfig.RETRIES_CONFIG).toString());
        assertTrue(retries > 0, "Retries should be > 0 for idempotent producer");
    }

    @Test
    void testExactlyOnceConfigFromFile() throws Exception {
        // Test loading the exactly-once configuration file
        Properties config = new Properties();
        
        // Simulate loading from exactly-once properties file
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        config.put("transactional.id", "kafka-poc-producer-txn");

        // Verify configuration is valid for exactly-once semantics
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(config)) {
            // If we can create the producer without exception, the config is valid
            assertNotNull(producer);
            
            // Test sending a message
            String topicName = "exactly-once-config-test";
            ProducerRecord<String, String> record = new ProducerRecord<>(topicName, "test-key", "test-value");
            
            RecordMetadata metadata = producer.send(record).get();
            assertNotNull(metadata);
            assertTrue(metadata.offset() >= 0);
        }
    }

    private Properties createIdempotentProducerConfig() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        
        // Idempotent producer settings
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        
        // Performance settings
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        
        return props;
    }

    private Properties createNonIdempotentProducerConfig() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        
        // Non-idempotent settings
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false");
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        props.put(ProducerConfig.RETRIES_CONFIG, 0);
        
        return props;
    }

    private Properties createConsumerConfig() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "idempotence-test-group-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        
        return props;
    }
}