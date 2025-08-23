package com.example.kafka.util;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public class PerformanceMetrics {
    private static final Logger logger = LoggerFactory.getLogger(PerformanceMetrics.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();
    
    private final String operationType;
    private final Instant startTime;
    private final AtomicLong totalOperations;
    private final AtomicLong successfulOperations;
    private final AtomicLong failedOperations;
    private final AtomicLong totalBytes;
    private final Map<String, AtomicLong> customCounters;
    private final List<Long> latencies;
    private final Map<String, Object> metadata;
    
    private volatile Instant endTime;
    private volatile boolean isRunning;
    
    public PerformanceMetrics(String operationType) {
        this.operationType = operationType;
        this.startTime = Instant.now();
        this.totalOperations = new AtomicLong(0);
        this.successfulOperations = new AtomicLong(0);
        this.failedOperations = new AtomicLong(0);
        this.totalBytes = new AtomicLong(0);
        this.customCounters = new ConcurrentHashMap<>();
        this.latencies = Collections.synchronizedList(new ArrayList<>());
        this.metadata = new ConcurrentHashMap<>();
        this.isRunning = true;
        
        logger.info("Performance metrics started for operation: {}", operationType);
    }
    
    public void recordOperation(boolean success, long bytes) {
        recordOperation(success, bytes, 0);
    }
    
    public void recordOperation(boolean success, long bytes, long latencyMs) {
        totalOperations.incrementAndGet();
        totalBytes.addAndGet(bytes);
        
        if (success) {
            successfulOperations.incrementAndGet();
        } else {
            failedOperations.incrementAndGet();
        }
        
        if (latencyMs > 0) {
            latencies.add(latencyMs);
        }
    }
    
    public void recordSuccess(long bytes) {
        recordOperation(true, bytes);
    }
    
    public void recordFailure(long bytes) {
        recordOperation(false, bytes);
    }
    
    public void recordLatency(long latencyMs) {
        if (latencyMs > 0) {
            latencies.add(latencyMs);
        }
    }
    
    public void incrementCounter(String counterName) {
        customCounters.computeIfAbsent(counterName, k -> new AtomicLong(0)).incrementAndGet();
    }
    
    public void addToCounter(String counterName, long value) {
        customCounters.computeIfAbsent(counterName, k -> new AtomicLong(0)).addAndGet(value);
    }
    
    public void setMetadata(String key, Object value) {
        metadata.put(key, value);
    }
    
    public void stop() {
        if (isRunning) {
            this.endTime = Instant.now();
            this.isRunning = false;
            logger.info("Performance metrics stopped for operation: {}", operationType);
        }
    }
    
    public Duration getDuration() {
        Instant end = isRunning ? Instant.now() : endTime;
        return Duration.between(startTime, end);
    }
    
    public double getThroughputOpsPerSecond() {
        Duration duration = getDuration();
        if (duration.isZero()) return 0.0;
        return totalOperations.get() / (duration.toMillis() / 1000.0);
    }
    
    public double getThroughputMBPerSecond() {
        Duration duration = getDuration();
        if (duration.isZero()) return 0.0;
        return (totalBytes.get() / 1024.0 / 1024.0) / (duration.toMillis() / 1000.0);
    }
    
    public double getSuccessRate() {
        long total = totalOperations.get();
        if (total == 0) return 0.0;
        return (successfulOperations.get() * 100.0) / total;
    }
    
    public LatencyStats getLatencyStats() {
        if (latencies.isEmpty()) {
            return new LatencyStats(0, 0, 0, 0, 0, 0);
        }
        
        List<Long> sortedLatencies = new ArrayList<>(latencies);
        Collections.sort(sortedLatencies);
        
        int size = sortedLatencies.size();
        long min = sortedLatencies.get(0);
        long max = sortedLatencies.get(size - 1);
        long p50 = sortedLatencies.get((int) (size * 0.5));
        long p95 = sortedLatencies.get((int) (size * 0.95));
        long p99 = sortedLatencies.get((int) (size * 0.99));
        
        double avg = sortedLatencies.stream().mapToLong(Long::longValue).average().orElse(0.0);
        
        return new LatencyStats(min, max, avg, p50, p95, p99);
    }
    
    public void printSummary() {
        stop();
        
        Duration duration = getDuration();
        LatencyStats latencyStats = getLatencyStats();
        
        logger.info("=== Performance Summary: {} ===", operationType);
        logger.info("Duration: {}ms ({:.2f}s)", duration.toMillis(), duration.toMillis() / 1000.0);
        logger.info("Total Operations: {}", totalOperations.get());
        logger.info("Successful Operations: {}", successfulOperations.get());
        logger.info("Failed Operations: {}", failedOperations.get());
        logger.info("Success Rate: {:.2f}%", getSuccessRate());
        logger.info("Total Bytes: {} ({:.2f} MB)", totalBytes.get(), totalBytes.get() / 1024.0 / 1024.0);
        logger.info("Throughput: {:.2f} ops/sec", getThroughputOpsPerSecond());
        logger.info("Throughput: {:.2f} MB/sec", getThroughputMBPerSecond());
        
        if (!latencies.isEmpty()) {
            logger.info("Latency Stats:");
            logger.info("  Min: {}ms", latencyStats.min());
            logger.info("  Max: {}ms", latencyStats.max());
            logger.info("  Avg: {:.2f}ms", latencyStats.avg());
            logger.info("  P50: {}ms", latencyStats.p50());
            logger.info("  P95: {}ms", latencyStats.p95());
            logger.info("  P99: {}ms", latencyStats.p99());
        }
        
        if (!customCounters.isEmpty()) {
            logger.info("Custom Counters:");
            customCounters.entrySet().stream()
                    .sorted(Map.Entry.comparingByKey())
                    .forEach(entry -> logger.info("  {}: {}", entry.getKey(), entry.getValue().get()));
        }
        
        if (!metadata.isEmpty()) {
            logger.info("Metadata:");
            metadata.entrySet().stream()
                    .sorted(Map.Entry.comparingByKey())
                    .forEach(entry -> logger.info("  {}: {}", entry.getKey(), entry.getValue()));
        }
        
        logger.info("=== End Performance Summary ===");
    }
    
    public Map<String, Object> getMetricsMap() {
        Duration duration = getDuration();
        LatencyStats latencyStats = getLatencyStats();
        
        Map<String, Object> metrics = new HashMap<>();
        metrics.put("operationType", operationType);
        metrics.put("startTime", startTime.toString());
        metrics.put("endTime", endTime != null ? endTime.toString() : null);
        metrics.put("durationMs", duration.toMillis());
        metrics.put("totalOperations", totalOperations.get());
        metrics.put("successfulOperations", successfulOperations.get());
        metrics.put("failedOperations", failedOperations.get());
        metrics.put("successRate", getSuccessRate());
        metrics.put("totalBytes", totalBytes.get());
        metrics.put("throughputOpsPerSec", getThroughputOpsPerSecond());
        metrics.put("throughputMBPerSec", getThroughputMBPerSecond());
        
        Map<String, Object> latencyMap = new HashMap<>();
        latencyMap.put("min", latencyStats.min());
        latencyMap.put("max", latencyStats.max());
        latencyMap.put("avg", latencyStats.avg());
        latencyMap.put("p50", latencyStats.p50());
        latencyMap.put("p95", latencyStats.p95());
        latencyMap.put("p99", latencyStats.p99());
        metrics.put("latency", latencyMap);
        
        if (!customCounters.isEmpty()) {
            Map<String, Long> counters = new HashMap<>();
            customCounters.forEach((k, v) -> counters.put(k, v.get()));
            metrics.put("customCounters", counters);
        }
        
        if (!metadata.isEmpty()) {
            metrics.put("metadata", new HashMap<>(metadata));
        }
        
        return metrics;
    }
    
    public String toJsonString() {
        try {
            return objectMapper.writerWithDefaultPrettyPrinter()
                    .writeValueAsString(getMetricsMap());
        } catch (Exception e) {
            logger.error("Failed to serialize metrics to JSON", e);
            return "{}";
        }
    }
    
    public record LatencyStats(long min, long max, double avg, long p50, long p95, long p99) {}
    
    // Getters for current values
    public long getTotalOperations() { return totalOperations.get(); }
    public long getSuccessfulOperations() { return successfulOperations.get(); }
    public long getFailedOperations() { return failedOperations.get(); }
    public long getTotalBytes() { return totalBytes.get(); }
    public String getOperationType() { return operationType; }
    public Instant getStartTime() { return startTime; }
    public Instant getEndTime() { return endTime; }
    public boolean isRunning() { return isRunning; }
    
    public long getCustomCounter(String counterName) {
        AtomicLong counter = customCounters.get(counterName);
        return counter != null ? counter.get() : 0;
    }
    
    public Object getMetadata(String key) {
        return metadata.get(key);
    }
}