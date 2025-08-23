package com.example.kafka.integration;

import com.example.kafka.consumer.KafkaConsumerApp;
import com.example.kafka.producer.KafkaProducerApp;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
class KafkaIntegrationTest {

    @Container
    static final KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"))
            .withExposedPorts(9093);

    @Test
    void testProducerConsumerIntegration() {
        String topicName = "integration-test-topic";
        String testMessage = "test-message-" + UUID.randomUUID();

        // Create producer
        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)) {
            // Send message
            ProducerRecord<String, String> record = new ProducerRecord<>(topicName, "test-key", testMessage);
            producer.send(record).get(); // Wait for send to complete
        } catch (Exception e) {
            fail("Failed to send message: " + e.getMessage());
        }

        // Create consumer
        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "test-group-" + UUID.randomUUID());
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {
            consumer.subscribe(Collections.singletonList(topicName));

            // Poll for messages
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(10));
            
            assertFalse(records.isEmpty(), "Should receive at least one message");

            boolean messageFound = false;
            for (ConsumerRecord<String, String> record : records) {
                if (testMessage.equals(record.value())) {
                    messageFound = true;
                    assertEquals("test-key", record.key());
                    break;
                }
            }

            assertTrue(messageFound, "Should find the test message");
        }
    }

    @Test
    void testMultipleMessages() {
        String topicName = "multi-message-test-topic";
        int messageCount = 5;

        // Producer properties
        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // Send multiple messages
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)) {
            for (int i = 0; i < messageCount; i++) {
                ProducerRecord<String, String> record = new ProducerRecord<>(
                        topicName, 
                        "key-" + i, 
                        "message-" + i
                );
                producer.send(record).get();
            }
        } catch (Exception e) {
            fail("Failed to send messages: " + e.getMessage());
        }

        // Consumer properties
        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "multi-test-group-" + UUID.randomUUID());
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");

        // Consume messages
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {
            consumer.subscribe(Collections.singletonList(topicName));

            int receivedCount = 0;
            long endTime = System.currentTimeMillis() + 15000; // 15 seconds timeout

            while (receivedCount < messageCount && System.currentTimeMillis() < endTime) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                receivedCount += records.count();
            }

            assertEquals(messageCount, receivedCount, "Should receive all sent messages");
        }
    }

    @Test
    void testProducerAppIntegration() {
        String topicName = "producer-app-test-topic";
        
        Properties config = new Properties();
        config.setProperty("bootstrap.servers", kafka.getBootstrapServers());
        config.setProperty("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        config.setProperty("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        config.setProperty("topic.name", topicName);
        config.setProperty("message.count", "3");
        config.setProperty("message.delay.ms", "0");
        config.setProperty("message.format", "json");
        config.setProperty("acks", "all");
        config.setProperty("retries", "0");

        // This tests that the producer app can be instantiated with valid config
        assertDoesNotThrow(() -> {
            KafkaProducerApp producer = new KafkaProducerApp(config);
            assertNotNull(producer);
        });
    }

    @Test
    void testConsumerAppIntegration() {
        String topicName = "consumer-app-test-topic";
        
        Properties config = new Properties();
        config.setProperty("bootstrap.servers", kafka.getBootstrapServers());
        config.setProperty("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        config.setProperty("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        config.setProperty("group.id", "test-consumer-group");
        config.setProperty("auto.offset.reset", "earliest");
        config.setProperty("enable.auto.commit", "true");
        config.setProperty("topic.names", topicName);
        config.setProperty("poll.timeout.ms", "1000");

        // This tests that the consumer app can be instantiated with valid config
        assertDoesNotThrow(() -> {
            KafkaConsumerApp consumer = new KafkaConsumerApp(config);
            assertNotNull(consumer);
        });
    }
}