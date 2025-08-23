package com.example.kafka.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

public class ConfigLoader {
    private static final Logger logger = LoggerFactory.getLogger(ConfigLoader.class);
    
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
        
        // Override with system properties
        properties.putAll(System.getProperties());
        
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
        logger.info("=== {} Configuration ===", description);
        properties.entrySet().stream()
                .sorted((a, b) -> a.getKey().toString().compareTo(b.getKey().toString()))
                .forEach(entry -> {
                    String key = entry.getKey().toString();
                    String value = entry.getValue().toString();
                    
                    // Mask sensitive values
                    if (key.toLowerCase().contains("password") || 
                        key.toLowerCase().contains("secret") ||
                        key.toLowerCase().contains("key")) {
                        value = "***";
                    }
                    
                    logger.info("  {}: {}", key, value);
                });
        logger.info("=== End {} Configuration ===", description);
    }
}