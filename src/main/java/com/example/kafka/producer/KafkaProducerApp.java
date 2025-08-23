package com.example.kafka.producer;

import com.example.kafka.util.ConfigLoader;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.Future;

public class KafkaProducerApp {
    private static final Logger logger = LoggerFactory.getLogger(KafkaProducerApp.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();
    
    private final KafkaProducer<String, String> producer;
    private final String topicName;
    private final int messageCount;
    private final long delayMs;
    private final String messageFormat;
    
    public KafkaProducerApp(Properties config) {
        this.producer = new KafkaProducer<>(config);
        this.topicName = config.getProperty("topic.name", "test-topic");
        this.messageCount = Integer.parseInt(config.getProperty("message.count", "100"));
        this.delayMs = Long.parseLong(config.getProperty("message.delay.ms", "1000"));
        this.messageFormat = config.getProperty("message.format", "json");
        
        logger.info("Producer initialized - Topic: {}, Messages: {}, Delay: {}ms, Format: {}", 
                   topicName, messageCount, delayMs, messageFormat);
    }
    
    public void produce() {
        logger.info("Starting to produce {} messages to topic '{}'", messageCount, topicName);
        
        long startTime = System.currentTimeMillis();
        int successCount = 0;
        int errorCount = 0;
        
        try {
            for (int i = 1; i <= messageCount; i++) {
                try {
                    String message = generateMessage(i);
                    String key = "key-" + i;
                    
                    ProducerRecord<String, String> record = new ProducerRecord<>(
                            topicName, key, message);
                    
                    final int messageId = i;
                    Future<RecordMetadata> future = producer.send(record, (metadata, exception) -> {
                        if (exception != null) {
                            logger.error("Error sending message {}: {}", messageId, exception.getMessage());
                        } else {
                            logger.debug("Message {} sent to partition {} offset {}", 
                                       messageId, metadata.partition(), metadata.offset());
                        }
                    });
                    
                    // For synchronous sending (optional)
                    if (Boolean.parseBoolean(System.getProperty("producer.sync", "false"))) {
                        future.get();
                    }
                    
                    successCount++;
                    
                    if (i % 10 == 0) {
                        logger.info("Sent {} messages", i);
                    }
                    
                    if (delayMs > 0) {
                        Thread.sleep(delayMs);
                    }
                    
                } catch (Exception e) {
                    logger.error("Error producing message {}: {}", i, e.getMessage());
                    errorCount++;
                }
            }
            
        } finally {
            producer.flush();
            long endTime = System.currentTimeMillis();
            double duration = (endTime - startTime) / 1000.0;
            double throughput = successCount / duration;
            
            logger.info("Production completed - Success: {}, Errors: {}, Duration: {}s, Throughput: {} msgs/sec", 
                       successCount, errorCount, String.format("%.2f", duration), String.format("%.2f", throughput));
            
            producer.close();
        }
    }
    
    private String generateMessage(int messageId) {
        try {
            switch (messageFormat.toLowerCase()) {
                case "json":
                    return generateJsonMessage(messageId);
                case "text":
                    return generateTextMessage(messageId);
                default:
                    return generateJsonMessage(messageId);
            }
        } catch (Exception e) {
            logger.error("Error generating message {}: {}", messageId, e.getMessage());
            return "Error generating message " + messageId;
        }
    }
    
    private String generateJsonMessage(int messageId) throws Exception {
        Map<String, Object> message = new HashMap<>();
        message.put("id", messageId);
        message.put("timestamp", Instant.now().toString());
        message.put("message", "Test message number " + messageId);
        message.put("producer", "kafka-poc-producer");
        message.put("version", "1.0.0");
        
        return objectMapper.writeValueAsString(message);
    }
    
    private String generateTextMessage(int messageId) {
        return String.format("Message %d sent at %s", messageId, Instant.now().toString());
    }
    
    public static void main(String[] args) {
        String configFile = "configs/producer-default.properties";
        
        if (args.length > 0) {
            configFile = "configs/" + args[0];
        }
        
        try {
            Properties config = ConfigLoader.loadProperties(configFile);
            ConfigLoader.logProperties(config, "Producer");
            
            KafkaProducerApp producerApp = new KafkaProducerApp(config);
            producerApp.produce();
            
        } catch (Exception e) {
            logger.error("Producer application failed: {}", e.getMessage(), e);
            System.exit(1);
        }
    }
}