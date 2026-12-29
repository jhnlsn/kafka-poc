package com.example.kafka.util;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;
import java.util.Set;

public class ConfigLoader {
    private static final Logger logger = LoggerFactory.getLogger(ConfigLoader.class);
    
    private static final Set<String> APP_SETTINGS = Set.of(
            "topic.name", "topic.names", "message.count", "message.delay.ms", "message.format",
            "duplicate.count", "simulate.network.issues", "poll.timeout.ms");

    public static Properties loadProperties(String configFile) {
        Properties properties = new Properties();
        
        try (InputStream input = ConfigLoader.class.getClassLoader()
                .getResourceAsStream(configFile)) {
            
            if (input == null) {
                logger.error("Unable to find config file: {}", configFile);
                throw new RuntimeException("Config file not found: " + configFile);
            }
            
            properties.load(input);
            logger.info("Loaded configuration from: {}", configFile);
            
        } catch (IOException e) {
            logger.error("Error loading configuration from: {}", configFile, e);
            throw new RuntimeException("Failed to load config: " + configFile, e);
        }
        
        // Keep unrelated JVM properties and credentials out of the Kafka client.
        for (String key : System.getProperties().stringPropertyNames()) {
            if (APP_SETTINGS.contains(key) || ProducerConfig.configNames().contains(key)
                    || ConsumerConfig.configNames().contains(key)) {
                properties.setProperty(key, System.getProperty(key));
            }
        }
        
        return properties;
    }
    
    public static Properties mergeProperties(Properties... propertiesArray) {
        Properties merged = new Properties();
        
        for (Properties props : propertiesArray) {
            if (props != null) {
                merged.putAll(props);
            }
        }
        
        return merged;
    }
    
    public static void logProperties(Properties properties, String description) {
        // Values may include JAAS credentials, tokens or private keys.
        logger.info("{} configuration keys: {}", description,
                properties.stringPropertyNames().stream().sorted().toList());
    }
}
