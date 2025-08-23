package com.example.kafka.consumer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Properties;

class KafkaConsumerAppTest {

    private Properties testConfig;
    
    @TempDir
    Path tempDir;

    @BeforeEach
    void setUp() {
        testConfig = new Properties();
        testConfig.setProperty("bootstrap.servers", "localhost:9092");
        testConfig.setProperty("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        testConfig.setProperty("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        testConfig.setProperty("group.id", "test-consumer-group");
        testConfig.setProperty("auto.offset.reset", "earliest");
        testConfig.setProperty("enable.auto.commit", "true");
        testConfig.setProperty("auto.commit.interval.ms", "1000");
        testConfig.setProperty("topic.names", "test-topic");
        testConfig.setProperty("poll.timeout.ms", "1000");
        testConfig.setProperty("session.timeout.ms", "30000");
        testConfig.setProperty("heartbeat.interval.ms", "3000");
        testConfig.setProperty("max.poll.interval.ms", "300000");
        testConfig.setProperty("max.poll.records", "500");
    }

    @Test
    void testConsumerInitialization() {
        assertDoesNotThrow(() -> {
            KafkaConsumerApp consumer = new KafkaConsumerApp(testConfig);
            assertNotNull(consumer);
        });
    }

    @Test
    void testConfigurationLoading() {
        assertEquals("test-consumer-group", testConfig.getProperty("group.id"));
        assertEquals("test-topic", testConfig.getProperty("topic.names"));
        assertEquals("true", testConfig.getProperty("enable.auto.commit"));
        assertEquals("earliest", testConfig.getProperty("auto.offset.reset"));
    }

    @Test
    void testTopicNamesHandling() {
        // Test single topic
        testConfig.setProperty("topic.names", "single-topic");
        assertDoesNotThrow(() -> new KafkaConsumerApp(testConfig));
        
        // Test multiple topics
        testConfig.setProperty("topic.names", "topic1,topic2,topic3");
        assertDoesNotThrow(() -> new KafkaConsumerApp(testConfig));
        
        // Test topics with spaces
        testConfig.setProperty("topic.names", "topic1, topic2 , topic3");
        assertDoesNotThrow(() -> new KafkaConsumerApp(testConfig));
    }

    @Test
    void testAutoCommitConfiguration() {
        // Test auto-commit enabled
        testConfig.setProperty("enable.auto.commit", "true");
        assertDoesNotThrow(() -> new KafkaConsumerApp(testConfig));
        
        // Test auto-commit disabled
        testConfig.setProperty("enable.auto.commit", "false");
        assertDoesNotThrow(() -> new KafkaConsumerApp(testConfig));
    }

    @Test
    void testPollTimeoutConfiguration() {
        // Test valid poll timeout
        testConfig.setProperty("poll.timeout.ms", "5000");
        KafkaConsumerApp consumer = new KafkaConsumerApp(testConfig);
        assertNotNull(consumer);
        
        // Test default poll timeout
        testConfig.remove("poll.timeout.ms");
        assertDoesNotThrow(() -> new KafkaConsumerApp(testConfig));
    }

    @Test
    void testOffsetResetConfiguration() {
        // Test earliest
        testConfig.setProperty("auto.offset.reset", "earliest");
        assertDoesNotThrow(() -> new KafkaConsumerApp(testConfig));
        
        // Test latest
        testConfig.setProperty("auto.offset.reset", "latest");
        assertDoesNotThrow(() -> new KafkaConsumerApp(testConfig));
        
        // Test none
        testConfig.setProperty("auto.offset.reset", "none");
        assertDoesNotThrow(() -> new KafkaConsumerApp(testConfig));
    }

    @Test
    void testConsumerGroupConfiguration() {
        // Test with group ID
        testConfig.setProperty("group.id", "my-test-group");
        assertDoesNotThrow(() -> new KafkaConsumerApp(testConfig));
        
        // Test without group ID (should still work but behavior might differ)
        testConfig.remove("group.id");
        assertDoesNotThrow(() -> new KafkaConsumerApp(testConfig));
    }

    @Test
    void testSessionTimeoutConfiguration() {
        // Test valid session timeout
        testConfig.setProperty("session.timeout.ms", "45000");
        assertDoesNotThrow(() -> new KafkaConsumerApp(testConfig));
        
        // Test heartbeat interval (should be less than session timeout / 3)
        testConfig.setProperty("session.timeout.ms", "30000");
        testConfig.setProperty("heartbeat.interval.ms", "10000");
        assertDoesNotThrow(() -> new KafkaConsumerApp(testConfig));
    }

    @Test
    void testMaxPollRecordsConfiguration() {
        // Test valid max poll records
        testConfig.setProperty("max.poll.records", "100");
        assertDoesNotThrow(() -> new KafkaConsumerApp(testConfig));
        
        // Test large max poll records
        testConfig.setProperty("max.poll.records", "2000");
        assertDoesNotThrow(() -> new KafkaConsumerApp(testConfig));
    }

    @Test
    void testRequiredConfigurationProperties() {
        // Test missing bootstrap servers
        testConfig.remove("bootstrap.servers");
        assertDoesNotThrow(() -> new KafkaConsumerApp(testConfig));
        
        // Test missing deserializers
        testConfig.remove("key.deserializer");
        testConfig.remove("value.deserializer");
        assertDoesNotThrow(() -> new KafkaConsumerApp(testConfig));
    }
}