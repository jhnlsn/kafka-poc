package com.example.kafka.producer;

import org.apache.kafka.common.KafkaException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

class KafkaProducerAppTest {

    private Properties testConfig;
    
    @TempDir
    Path tempDir;

    @BeforeEach
    void setUp() {
        testConfig = new Properties();
        testConfig.setProperty("bootstrap.servers", "localhost:9092");
        testConfig.setProperty("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        testConfig.setProperty("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        testConfig.setProperty("topic.name", "test-topic");
        testConfig.setProperty("message.count", "5");
        testConfig.setProperty("message.delay.ms", "0");
        testConfig.setProperty("message.format", "json");
        testConfig.setProperty("acks", "all");
        testConfig.setProperty("retries", "0");
        testConfig.setProperty("batch.size", "1000");
        testConfig.setProperty("linger.ms", "0");
        testConfig.setProperty("buffer.memory", "1048576");
        testConfig.setProperty("compression.type", "none");
    }

    @Test
    void testProducerInitialization() {
        assertDoesNotThrow(() -> {
            KafkaProducerApp producer = new KafkaProducerApp(testConfig);
            assertNotNull(producer);
        });
    }

    @Test
    void testConfigurationLoading() {
        assertEquals("test-topic", testConfig.getProperty("topic.name"));
        assertEquals("5", testConfig.getProperty("message.count"));
        assertEquals("json", testConfig.getProperty("message.format"));
        assertEquals("all", testConfig.getProperty("acks"));
    }

    @Test
    void testMessageFormatValidation() {
        // Test JSON format
        testConfig.setProperty("message.format", "json");
        assertDoesNotThrow(() -> new KafkaProducerApp(testConfig));
        
        // Test text format
        testConfig.setProperty("message.format", "text");
        assertDoesNotThrow(() -> new KafkaProducerApp(testConfig));
        
        // Test default format (should default to json)
        testConfig.remove("message.format");
        assertDoesNotThrow(() -> new KafkaProducerApp(testConfig));
    }

    @Test
    void testMessageCountValidation() {
        // Test valid message count
        testConfig.setProperty("message.count", "10");
        assertDoesNotThrow(() -> new KafkaProducerApp(testConfig));
        
        // Test default message count
        testConfig.remove("message.count");
        assertDoesNotThrow(() -> new KafkaProducerApp(testConfig));
    }

    @Test
    void testMessageDelayValidation() {
        // Test valid delay
        testConfig.setProperty("message.delay.ms", "500");
        assertDoesNotThrow(() -> new KafkaProducerApp(testConfig));
        
        // Test zero delay
        testConfig.setProperty("message.delay.ms", "0");
        assertDoesNotThrow(() -> new KafkaProducerApp(testConfig));
        
        // Test default delay
        testConfig.remove("message.delay.ms");
        assertDoesNotThrow(() -> new KafkaProducerApp(testConfig));
    }

    @Test
    void testRequiredConfigurationProperties() {
        testConfig.remove("bootstrap.servers");
        assertThrows(KafkaException.class, () -> new KafkaProducerApp(testConfig));

        testConfig.setProperty("bootstrap.servers", "localhost:9092");
        testConfig.remove("key.serializer");
        assertThrows(KafkaException.class, () -> new KafkaProducerApp(testConfig));
    }

    @Test
    void testProducerConfiguration() {
        KafkaProducerApp producer = new KafkaProducerApp(testConfig);
        
        // Verify producer was created (we can't easily test the internal KafkaProducer without integration tests)
        assertNotNull(producer);
    }
}