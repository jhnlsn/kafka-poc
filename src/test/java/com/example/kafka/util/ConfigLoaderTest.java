package com.example.kafka.util;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

class ConfigLoaderTest {

    @TempDir
    Path tempDir;

    private Path testConfigFile;

    @BeforeEach
    void setUp() throws IOException {
        testConfigFile = tempDir.resolve("test.properties");
        String configContent = """
                bootstrap.servers=localhost:9092
                topic.name=test-topic
                message.count=10
                message.delay.ms=500
                acks=all
                """;
        Files.writeString(testConfigFile, configContent);
    }

    @Test
    void testLoadValidPropertiesFile() {
        // Note: This test would need the properties file to be in the classpath
        // For now, we'll test the basic functionality
        assertDoesNotThrow(() -> {
            Properties props = new Properties();
            props.setProperty("test.key", "test.value");
            ConfigLoader.logProperties(props, "Test");
        });
    }

    @Test
    void testMergeProperties() {
        Properties props1 = new Properties();
        props1.setProperty("key1", "value1");
        props1.setProperty("common", "from-props1");

        Properties props2 = new Properties();
        props2.setProperty("key2", "value2");
        props2.setProperty("common", "from-props2");

        Properties merged = ConfigLoader.mergeProperties(props1, props2);

        assertEquals("value1", merged.getProperty("key1"));
        assertEquals("value2", merged.getProperty("key2"));
        assertEquals("from-props2", merged.getProperty("common")); // props2 should override
    }

    @Test
    void testMergePropertiesWithNulls() {
        Properties props1 = new Properties();
        props1.setProperty("key1", "value1");

        Properties merged = ConfigLoader.mergeProperties(props1, null);

        assertEquals("value1", merged.getProperty("key1"));
        assertEquals(1, merged.size());
    }

    @Test
    void testMergeMultipleProperties() {
        Properties props1 = new Properties();
        props1.setProperty("key1", "value1");

        Properties props2 = new Properties();
        props2.setProperty("key2", "value2");

        Properties props3 = new Properties();
        props3.setProperty("key3", "value3");

        Properties merged = ConfigLoader.mergeProperties(props1, props2, props3);

        assertEquals("value1", merged.getProperty("key1"));
        assertEquals("value2", merged.getProperty("key2"));
        assertEquals("value3", merged.getProperty("key3"));
        assertEquals(3, merged.size());
    }

    @Test
    void testLogPropertiesWithSensitiveData() {
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", "localhost:9092");
        props.setProperty("ssl.keystore.password", "secret123");
        props.setProperty("ssl.key.password", "mysecret");
        props.setProperty("sasl.jaas.config", "sensitive-config");

        Logger logger = (Logger) LoggerFactory.getLogger(ConfigLoader.class);
        ListAppender<ILoggingEvent> events = new ListAppender<>();
        events.start();
        logger.addAppender(events);
        try {
            ConfigLoader.logProperties(props, "Test Config");
            assertFalse(events.list.isEmpty());
            for (ILoggingEvent event : events.list) {
                for (String key : props.stringPropertyNames()) {
                    assertFalse(event.getFormattedMessage().contains(props.getProperty(key)));
                }
            }
        } finally {
            logger.detachAppender(events);
            events.stop();
        }
    }

    @Test
    void testLogPropertiesEmpty() {
        Properties props = new Properties();
        assertDoesNotThrow(() -> ConfigLoader.logProperties(props, "Empty Config"));
    }

    @Test
    void testLogPropertiesNull() {
        assertThrows(NullPointerException.class, () -> 
            ConfigLoader.logProperties(null, "Null Config"));
    }

    @Test
    void testLoadNonExistentFile() {
        assertThrows(RuntimeException.class, () -> 
            ConfigLoader.loadProperties("non-existent-file.properties"));
    }
}