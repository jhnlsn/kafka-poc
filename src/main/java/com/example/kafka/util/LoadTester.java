package com.example.kafka.util;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

public class LoadTester {
    private static final Logger logger = LoggerFactory.getLogger(LoadTester.class);
    
    private final Properties producerConfig;
    private final String topicName;
    private final int threadCount;
    private final Duration testDuration;
    private final int messageSize;
    private final int targetThroughput; // messages per second, 0 = unlimited
    
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final ExecutorService executorService;
    private final PerformanceMetrics metrics;
    private final Random random = new Random();
    
    public LoadTester(Properties producerConfig, String topicName, int threadCount, 
                      Duration testDuration, int messageSize, int targetThroughput) {
        this.producerConfig = producerConfig;
        this.topicName = topicName;
        this.threadCount = threadCount;
        this.testDuration = testDuration;
        this.messageSize = messageSize;
        this.targetThroughput = targetThroughput;
        
        this.executorService = Executors.newFixedThreadPool(threadCount);
        this.metrics = new PerformanceMetrics("LoadTest-" + topicName);
        
        // Set metadata
        metrics.setMetadata("topicName", topicName);
        metrics.setMetadata("threadCount", threadCount);
        metrics.setMetadata("testDurationSeconds", testDuration.getSeconds());
        metrics.setMetadata("messageSizeBytes", messageSize);
        metrics.setMetadata("targetThroughput", targetThroughput);
        
        logger.info("Load tester initialized - Topic: {}, Threads: {}, Duration: {}s, Message Size: {} bytes, Target: {} msgs/sec",
                   topicName, threadCount, testDuration.getSeconds(), messageSize, 
                   targetThroughput == 0 ? "unlimited" : targetThroughput);
    }
    
    public PerformanceMetrics runLoadTest() {
        if (running.compareAndSet(false, true)) {
            logger.info("Starting load test...");
            
            // Calculate per-thread throughput limit
            int perThreadThroughput = targetThroughput > 0 ? targetThroughput / threadCount : 0;
            
            // Submit producer tasks
            CompletableFuture<?>[] futures = new CompletableFuture<?>[threadCount];
            for (int i = 0; i < threadCount; i++) {
                final int threadId = i;
                futures[i] = CompletableFuture.runAsync(() -> 
                    runProducerThread(threadId, perThreadThroughput), executorService);
            }
            
            try {
                // Wait for test duration
                Thread.sleep(testDuration.toMillis());
                
                // Stop the test
                running.set(false);
                
                // Wait for all threads to complete
                CompletableFuture.allOf(futures).get(10, TimeUnit.SECONDS);
                
            } catch (InterruptedException e) {
                logger.warn("Load test interrupted", e);
                Thread.currentThread().interrupt();
            } catch (ExecutionException | TimeoutException e) {
                logger.error("Error waiting for load test completion", e);
            } finally {
                running.set(false);
                executorService.shutdown();
                metrics.stop();
            }
            
            metrics.printSummary();
            return metrics;
        } else {
            throw new IllegalStateException("Load test is already running");
        }
    }
    
    private void runProducerThread(int threadId, int targetThroughputPerThread) {
        logger.debug("Producer thread {} starting", threadId);
        
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerConfig)) {
            long intervalMs = targetThroughputPerThread > 0 ? 1000 / targetThroughputPerThread : 0;
            long lastSendTime = System.currentTimeMillis();
            int messageCount = 0;
            
            while (running.get()) {
                try {
                    // Generate message
                    String key = "thread-" + threadId + "-msg-" + messageCount;
                    String message = generateMessage(messageSize, threadId, messageCount);
                    
                    long sendStartTime = System.currentTimeMillis();
                    
                    // Send message
                    ProducerRecord<String, String> record = new ProducerRecord<>(topicName, key, message);
                    producer.send(record, (metadata, exception) -> {
                        long latency = System.currentTimeMillis() - sendStartTime;
                        
                        if (exception != null) {
                            metrics.recordFailure(message.length());
                            metrics.incrementCounter("errors_thread_" + threadId);
                            logger.debug("Send failed for thread {}: {}", threadId, exception.getMessage());
                        } else {
                            metrics.recordOperation(true, message.length(), latency);
                            metrics.incrementCounter("success_thread_" + threadId);
                        }
                    });
                    
                    messageCount++;
                    
                    // Rate limiting
                    if (intervalMs > 0) {
                        long elapsed = System.currentTimeMillis() - lastSendTime;
                        if (elapsed < intervalMs) {
                            Thread.sleep(intervalMs - elapsed);
                        }
                        lastSendTime = System.currentTimeMillis();
                    }
                    
                } catch (InterruptedException e) {
                    logger.debug("Producer thread {} interrupted", threadId);
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception e) {
                    logger.error("Error in producer thread {}: {}", threadId, e.getMessage());
                    metrics.incrementCounter("exceptions_thread_" + threadId);
                }
            }
            
            // Flush any remaining messages
            producer.flush();
            
        } catch (Exception e) {
            logger.error("Producer thread {} failed: {}", threadId, e.getMessage());
        }
        
        logger.debug("Producer thread {} completed", threadId);
    }
    
    private String generateMessage(int size, int threadId, int messageCount) {
        if (size <= 100) {
            // For small messages, create JSON-like structure
            return String.format("{\"threadId\":%d,\"messageId\":%d,\"timestamp\":\"%s\",\"data\":\"%s\"}", 
                                threadId, messageCount, Instant.now(), 
                                generateRandomString(Math.max(1, size - 80)));
        } else {
            // For larger messages, pad with random data
            StringBuilder sb = new StringBuilder(size);
            sb.append(String.format("{\"threadId\":%d,\"messageId\":%d,\"timestamp\":\"%s\",\"data\":\"", 
                                   threadId, messageCount, Instant.now()));
            
            int remainingSize = size - sb.length() - 2; // Account for closing quotes and brace
            sb.append(generateRandomString(Math.max(1, remainingSize)));
            sb.append("\"}");
            
            return sb.toString();
        }
    }
    
    private String generateRandomString(int length) {
        StringBuilder sb = new StringBuilder(length);
        String chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
        
        for (int i = 0; i < length; i++) {
            sb.append(chars.charAt(random.nextInt(chars.length())));
        }
        
        return sb.toString();
    }
    
    public void shutdown() {
        running.set(false);
        if (!executorService.isShutdown()) {
            executorService.shutdown();
            try {
                if (!executorService.awaitTermination(5, TimeUnit.SECONDS)) {
                    executorService.shutdownNow();
                }
            } catch (InterruptedException e) {
                executorService.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
    }
    
    public static void main(String[] args) {
        if (args.length < 6) {
            System.out.println("Usage: LoadTester <bootstrap-servers> <topic> <threads> <duration-seconds> <message-size> <target-throughput>");
            System.out.println("  target-throughput: messages per second, 0 for unlimited");
            System.exit(1);
        }
        
        String bootstrapServers = args[0];
        String topicName = args[1];
        int threadCount = Integer.parseInt(args[2]);
        Duration testDuration = Duration.ofSeconds(Integer.parseInt(args[3]));
        int messageSize = Integer.parseInt(args[4]);
        int targetThroughput = Integer.parseInt(args[5]);
        
        // Configure producer
        Properties producerConfig = new Properties();
        producerConfig.put("bootstrap.servers", bootstrapServers);
        producerConfig.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        producerConfig.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        producerConfig.put("acks", "all");
        producerConfig.put("retries", "3");
        producerConfig.put("batch.size", "16384");
        producerConfig.put("linger.ms", "1");
        producerConfig.put("buffer.memory", "33554432");
        producerConfig.put("compression.type", "lz4");
        
        LoadTester loadTester = new LoadTester(producerConfig, topicName, threadCount, 
                                               testDuration, messageSize, targetThroughput);
        
        // Add shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(loadTester::shutdown));
        
        try {
            PerformanceMetrics results = loadTester.runLoadTest();
            
            // Export results to file if requested
            String exportFile = System.getProperty("export.file");
            if (exportFile != null) {
                try {
                    java.nio.file.Files.writeString(java.nio.file.Paths.get(exportFile), 
                                                   results.toJsonString());
                    System.out.println("Results exported to: " + exportFile);
                } catch (Exception e) {
                    System.err.println("Failed to export results: " + e.getMessage());
                }
            }
            
        } catch (Exception e) {
            System.err.println("Load test failed: " + e.getMessage());
            e.printStackTrace();
        }
    }
}