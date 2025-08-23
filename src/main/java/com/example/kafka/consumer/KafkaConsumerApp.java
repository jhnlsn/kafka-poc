package com.example.kafka.consumer;

import com.example.kafka.util.ConfigLoader;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Arrays;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

public class KafkaConsumerApp {
    private static final Logger logger = LoggerFactory.getLogger(KafkaConsumerApp.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();
    
    private final KafkaConsumer<String, String> consumer;
    private final String[] topics;
    private final Duration pollTimeout;
    private final boolean autoCommit;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final CountDownLatch shutdownLatch = new CountDownLatch(1);
    
    public KafkaConsumerApp(Properties config) {
        this.consumer = new KafkaConsumer<>(config);
        this.topics = config.getProperty("topic.names", "test-topic").split(",");
        this.pollTimeout = Duration.ofMillis(Long.parseLong(
                config.getProperty("poll.timeout.ms", "1000")));
        this.autoCommit = Boolean.parseBoolean(
                config.getProperty("enable.auto.commit", "true"));
        
        // Clean up topic names
        for (int i = 0; i < topics.length; i++) {
            topics[i] = topics[i].trim();
        }
        
        logger.info("Consumer initialized - Topics: {}, Poll timeout: {}ms, Auto-commit: {}", 
                   Arrays.toString(topics), pollTimeout.toMillis(), autoCommit);
        
        // Graceful shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(this::shutdown));
    }
    
    public void consume() {
        try {
            consumer.subscribe(Arrays.asList(topics));
            running.set(true);
            
            logger.info("Starting to consume messages from topics: {}", Arrays.toString(topics));
            
            long messageCount = 0;
            long startTime = System.currentTimeMillis();
            
            while (running.get()) {
                try {
                    ConsumerRecords<String, String> records = consumer.poll(pollTimeout);
                    
                    if (records.isEmpty()) {
                        logger.debug("No messages received in this poll cycle");
                        continue;
                    }
                    
                    for (ConsumerRecord<String, String> record : records) {
                        processMessage(record);
                        messageCount++;
                        
                        if (messageCount % 10 == 0) {
                            logger.info("Processed {} messages", messageCount);
                        }
                    }
                    
                    // Manual commit if auto-commit is disabled
                    if (!autoCommit) {
                        consumer.commitSync();
                        logger.debug("Manually committed offsets");
                    }
                    
                } catch (WakeupException e) {
                    logger.info("Consumer wakeup received, shutting down...");
                    break;
                } catch (Exception e) {
                    logger.error("Error during message consumption: {}", e.getMessage(), e);
                    // Continue processing other messages
                }
            }
            
            long endTime = System.currentTimeMillis();
            double duration = (endTime - startTime) / 1000.0;
            double throughput = messageCount / duration;
            
            logger.info("Consumption completed - Messages: {}, Duration: {}s, Throughput: {} msgs/sec", 
                       messageCount, String.format("%.2f", duration), String.format("%.2f", throughput));
                       
        } catch (Exception e) {
            logger.error("Consumer application failed: {}", e.getMessage(), e);
        } finally {
            consumer.close();
            shutdownLatch.countDown();
            logger.info("Consumer closed");
        }
    }
    
    private void processMessage(ConsumerRecord<String, String> record) {
        try {
            logger.info("Processing message - Topic: {}, Partition: {}, Offset: {}, Key: {}", 
                       record.topic(), record.partition(), record.offset(), record.key());
            
            String value = record.value();
            
            // Try to parse as JSON for pretty logging
            try {
                JsonNode jsonNode = objectMapper.readTree(value);
                logger.info("Message content: {}", objectMapper.writerWithDefaultPrettyPrinter()
                           .writeValueAsString(jsonNode));
            } catch (Exception e) {
                // Not JSON, log as plain text
                logger.info("Message content: {}", value);
            }
            
            // Add custom processing logic here
            processCustomLogic(record);
            
        } catch (Exception e) {
            logger.error("Error processing message from topic {}, partition {}, offset {}: {}", 
                        record.topic(), record.partition(), record.offset(), e.getMessage());
        }
    }
    
    private void processCustomLogic(ConsumerRecord<String, String> record) {
        // Placeholder for custom message processing logic
        // This could include:
        // - Database operations
        // - External API calls  
        // - Message transformation
        // - Error handling and retry logic
        
        logger.debug("Custom processing for message key: {}", record.key());
    }
    
    public void shutdown() {
        logger.info("Shutdown initiated...");
        running.set(false);
        consumer.wakeup();
        
        try {
            shutdownLatch.await();
        } catch (InterruptedException e) {
            logger.error("Interrupted while waiting for consumer to close", e);
            Thread.currentThread().interrupt();
        }
    }
    
    public static void main(String[] args) {
        String configFile = "configs/consumer-default.properties";
        
        if (args.length > 0) {
            configFile = "configs/" + args[0];
        }
        
        try {
            Properties config = ConfigLoader.loadProperties(configFile);
            ConfigLoader.logProperties(config, "Consumer");
            
            KafkaConsumerApp consumerApp = new KafkaConsumerApp(config);
            consumerApp.consume();
            
        } catch (Exception e) {
            logger.error("Consumer application failed: {}", e.getMessage(), e);
            System.exit(1);
        }
    }
}