package com.example.kafka.integration;

import com.example.kafka.util.ConfigLoader;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

import java.util.Properties;

/**
 * Tests for idempotent producer configuration.
 * These tests validate configuration without requiring a running Kafka cluster.
 */
class IdempotenceConfigTest {

    @Test
    void testExactlyOnceConfigurationFile() {
        Properties config = ConfigLoader.loadProperties("configs/producer-exactly-once.properties");
        
        // Verify idempotence is enabled
        assertEquals("true", config.getProperty("enable.idempotence"), 
                    "Idempotence should be enabled");
        
        // Verify acks is set to all
        assertEquals("all", config.getProperty("acks"), 
                    "Acks should be set to 'all' for exactly-once semantics");
        
        // Verify retries is set to maximum
        assertEquals("2147483647", config.getProperty("retries"), 
                    "Retries should be set to maximum for exactly-once semantics");
        
        // Verify max in flight requests is compatible with idempotence
        String maxInFlightStr = config.getProperty("max.in.flight.requests.per.connection");
        assertNotNull(maxInFlightStr, "Max in flight requests should be configured");
        int maxInFlight = Integer.parseInt(maxInFlightStr);
        assertTrue(maxInFlight <= 5, 
                  "Max in flight requests should be <= 5 for idempotent producer");
        
        // This profile enables idempotence without starting transactions.
        assertNull(config.getProperty("transactional.id"));
        
        // Verify compression is configured for better performance
        assertNotNull(config.getProperty("compression.type"), 
                     "Compression should be configured");
    }

    @Test
    void testIdempotentProducerRequiredSettings() {
        // Test that we understand the required settings for idempotent producer
        Properties config = new Properties();
        
        // Required settings for idempotent producer
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        
        // Verify settings
        assertEquals("true", config.get(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG));
        assertEquals("all", config.get(ProducerConfig.ACKS_CONFIG));
        assertEquals(Integer.MAX_VALUE, config.get(ProducerConfig.RETRIES_CONFIG));
        assertEquals(5, config.get(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION));
    }

    @Test
    void testIdempotentVsDefaultConfigDifferences() {
        Properties exactlyOnceConfig = ConfigLoader.loadProperties("configs/producer-exactly-once.properties");
        Properties defaultConfig = ConfigLoader.loadProperties("configs/producer-default.properties");
        
        // Compare key differences
        assertEquals("true", exactlyOnceConfig.getProperty("enable.idempotence"));
        assertEquals("true", defaultConfig.getProperty("enable.idempotence")); // Default also has idempotence
        
        // Both should have acks=all for reliability
        assertEquals("all", exactlyOnceConfig.getProperty("acks"));
        assertEquals("all", defaultConfig.getProperty("acks"));
        
        Properties transactional = ConfigLoader.loadProperties("configs/producer-transactional.properties");
        assertNotNull(transactional.getProperty("transactional.id"));
        assertNull(exactlyOnceConfig.getProperty("transactional.id"));
        assertNull(defaultConfig.getProperty("transactional.id"));
        
        // Both should have high retries for reliability
        assertEquals("2147483647", exactlyOnceConfig.getProperty("retries"));
        assertEquals("2147483647", defaultConfig.getProperty("retries"));
    }

    @Test
    void testConfigurationLoadingWithSystemProperties() {
        // Test that system properties override config file values
        System.setProperty("enable.idempotence", "false");
        System.setProperty("test.override", "system-value");
        
        try {
            Properties config = ConfigLoader.loadProperties("configs/producer-exactly-once.properties");
            
            // System property should override file value
            assertEquals("false", config.getProperty("enable.idempotence"));
            assertNull(config.getProperty("test.override"));
            
        } finally {
            // Clean up system properties
            System.clearProperty("enable.idempotence");
            System.clearProperty("test.override");
        }
    }

    @Test
    void testCompressionConfigurationForIdempotence() {
        Properties config = ConfigLoader.loadProperties("configs/producer-exactly-once.properties");
        
        String compressionType = config.getProperty("compression.type");
        assertNotNull(compressionType, "Compression should be configured");
        
        // Verify it's a valid compression type
        assertTrue(
            "none".equals(compressionType) || 
            "gzip".equals(compressionType) || 
            "snappy".equals(compressionType) || 
            "lz4".equals(compressionType) || 
            "zstd".equals(compressionType),
            "Should use a valid compression type: " + compressionType
        );
    }

    @Test
    void testBatchingConfigurationForIdempotence() {
        Properties config = ConfigLoader.loadProperties("configs/producer-exactly-once.properties");
        
        // Verify batching settings for performance with exactly-once
        String batchSize = config.getProperty("batch.size");
        assertNotNull(batchSize, "Batch size should be configured");
        
        int batchSizeInt = Integer.parseInt(batchSize);
        assertTrue(batchSizeInt > 0, "Batch size should be positive");
        
        String lingerMs = config.getProperty("linger.ms");
        assertNotNull(lingerMs, "Linger time should be configured");
        
        int lingerMsInt = Integer.parseInt(lingerMs);
        assertTrue(lingerMsInt >= 0, "Linger time should be non-negative");
    }
}