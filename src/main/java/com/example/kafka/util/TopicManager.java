package com.example.kafka.util;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.KafkaFuture;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class TopicManager {
    private static final Logger logger = LoggerFactory.getLogger(TopicManager.class);
    
    private final AdminClient adminClient;
    private final int defaultTimeoutSeconds;
    
    public TopicManager(Properties adminConfig) {
        this.adminClient = AdminClient.create(adminConfig);
        this.defaultTimeoutSeconds = Integer.parseInt(
                adminConfig.getProperty("admin.timeout.seconds", "30"));
        logger.info("TopicManager initialized with timeout: {}s", defaultTimeoutSeconds);
    }
    
    public TopicManager(String bootstrapServers) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(AdminClientConfig.CLIENT_ID_CONFIG, "topic-manager");
        this.adminClient = AdminClient.create(props);
        this.defaultTimeoutSeconds = 30;
        logger.info("TopicManager initialized with bootstrap servers: {}", bootstrapServers);
    }
    
    public boolean createTopic(String topicName, int partitions, int replicationFactor) {
        return createTopic(topicName, partitions, replicationFactor, Collections.emptyMap());
    }
    
    public boolean createTopic(String topicName, int partitions, int replicationFactor, 
                               Map<String, String> configs) {
        try {
            NewTopic newTopic = new NewTopic(topicName, partitions, (short) replicationFactor);
            if (!configs.isEmpty()) {
                newTopic.configs(configs);
            }
            
            CreateTopicsResult result = adminClient.createTopics(Collections.singletonList(newTopic));
            result.values().get(topicName).get(defaultTimeoutSeconds, TimeUnit.SECONDS);
            
            logger.info("Successfully created topic: {} (partitions: {}, replication: {})", 
                       topicName, partitions, replicationFactor);
            return true;
            
        } catch (ExecutionException e) {
            if (e.getCause() instanceof org.apache.kafka.common.errors.TopicExistsException) {
                logger.info("Topic already exists: {}", topicName);
                return true;
            }
            logger.error("Failed to create topic {}: {}", topicName, e.getMessage());
            return false;
        } catch (InterruptedException | TimeoutException e) {
            logger.error("Timeout or interruption creating topic {}: {}", topicName, e.getMessage());
            return false;
        }
    }
    
    public boolean deleteTopic(String topicName) {
        try {
            DeleteTopicsResult result = adminClient.deleteTopics(Collections.singletonList(topicName));
            result.topicNameValues().get(topicName).get(defaultTimeoutSeconds, TimeUnit.SECONDS);
            
            logger.info("Successfully deleted topic: {}", topicName);
            return true;
            
        } catch (ExecutionException e) {
            if (e.getCause() instanceof org.apache.kafka.common.errors.UnknownTopicOrPartitionException) {
                logger.info("Topic does not exist: {}", topicName);
                return true;
            }
            logger.error("Failed to delete topic {}: {}", topicName, e.getMessage());
            return false;
        } catch (InterruptedException | TimeoutException e) {
            logger.error("Timeout or interruption deleting topic {}: {}", topicName, e.getMessage());
            return false;
        }
    }
    
    public Set<String> listTopics() {
        try {
            ListTopicsResult result = adminClient.listTopics();
            Set<String> topicNames = result.names().get(defaultTimeoutSeconds, TimeUnit.SECONDS);
            
            logger.debug("Found {} topics", topicNames.size());
            return topicNames;
            
        } catch (InterruptedException | ExecutionException | TimeoutException e) {
            logger.error("Failed to list topics: {}", e.getMessage());
            return Collections.emptySet();
        }
    }
    
    public boolean topicExists(String topicName) {
        return listTopics().contains(topicName);
    }
    
    public Map<String, TopicDescription> describeTopics(Collection<String> topicNames) {
        try {
            DescribeTopicsResult result = adminClient.describeTopics(topicNames);
            Map<String, KafkaFuture<TopicDescription>> values = result.topicNameValues();
            Map<String, TopicDescription> descriptions = new HashMap<>();
            
            for (Map.Entry<String, KafkaFuture<TopicDescription>> entry : values.entrySet()) {
                try {
                    descriptions.put(entry.getKey(), 
                                   entry.getValue().get(defaultTimeoutSeconds, TimeUnit.SECONDS));
                } catch (ExecutionException | TimeoutException e) {
                    logger.warn("Failed to describe topic {}: {}", entry.getKey(), e.getMessage());
                }
            }
            
            return descriptions;
            
        } catch (InterruptedException e) {
            logger.error("Interrupted while describing topics: {}", e.getMessage());
            Thread.currentThread().interrupt();
            return Collections.emptyMap();
        }
    }
    
    public void printTopicInfo(String topicName) {
        Map<String, TopicDescription> descriptions = describeTopics(Collections.singletonList(topicName));
        TopicDescription description = descriptions.get(topicName);
        
        if (description == null) {
            logger.info("Topic '{}' not found", topicName);
            return;
        }
        
        logger.info("=== Topic Information: {} ===", topicName);
        logger.info("Topic ID: {}", description.topicId());
        logger.info("Partitions: {}", description.partitions().size());
        
        description.partitions().forEach(partition -> {
            logger.info("  Partition {}: Leader={}, Replicas={}, ISR={}", 
                       partition.partition(),
                       partition.leader().id(),
                       partition.replicas().stream().map(node -> String.valueOf(node.id())).toList(),
                       partition.isr().stream().map(node -> String.valueOf(node.id())).toList());
        });
    }
    
    public boolean createTopicsFromConfig(Properties topicConfig) {
        boolean allSuccess = true;
        
        for (String key : topicConfig.stringPropertyNames()) {
            if (key.startsWith("topic.")) {
                String topicName = key.substring(6); // Remove "topic." prefix
                String[] config = topicConfig.getProperty(key).split(",");
                
                if (config.length >= 2) {
                    try {
                        int partitions = Integer.parseInt(config[0].trim());
                        int replicationFactor = Integer.parseInt(config[1].trim());
                        
                        Map<String, String> configs = new HashMap<>();
                        if (config.length > 2) {
                            for (int i = 2; i < config.length; i++) {
                                String[] configPair = config[i].trim().split("=");
                                if (configPair.length == 2) {
                                    configs.put(configPair[0].trim(), configPair[1].trim());
                                }
                            }
                        }
                        
                        boolean success = createTopic(topicName, partitions, replicationFactor, configs);
                        allSuccess = allSuccess && success;
                        
                    } catch (NumberFormatException e) {
                        logger.error("Invalid topic configuration for {}: {}", topicName, topicConfig.getProperty(key));
                        allSuccess = false;
                    }
                }
            }
        }
        
        return allSuccess;
    }
    
    public void close() {
        try {
            adminClient.close();
            logger.debug("TopicManager closed");
        } catch (Exception e) {
            logger.warn("Error closing TopicManager: {}", e.getMessage());
        }
    }
    
    public static void main(String[] args) {
        if (args.length < 1) {
            System.out.println("Usage: TopicManager <command> [args...]");
            System.out.println("Commands:");
            System.out.println("  list - List all topics");
            System.out.println("  create <name> <partitions> <replication> - Create topic");
            System.out.println("  delete <name> - Delete topic");
            System.out.println("  describe <name> - Describe topic");
            return;
        }
        
        String bootstrapServers = System.getProperty("bootstrap.servers", "localhost:9092,localhost:9093,localhost:9094");
        TopicManager manager = new TopicManager(bootstrapServers);
        
        try {
            String command = args[0].toLowerCase();
            
            switch (command) {
                case "list":
                    Set<String> topics = manager.listTopics();
                    System.out.println("Topics (" + topics.size() + "):");
                    topics.forEach(topic -> System.out.println("  " + topic));
                    break;
                    
                case "create":
                    if (args.length >= 4) {
                        String name = args[1];
                        int partitions = Integer.parseInt(args[2]);
                        int replication = Integer.parseInt(args[3]);
                        boolean success = manager.createTopic(name, partitions, replication);
                        System.out.println(success ? "Topic created successfully" : "Failed to create topic");
                    } else {
                        System.out.println("Usage: create <name> <partitions> <replication>");
                    }
                    break;
                    
                case "delete":
                    if (args.length >= 2) {
                        String name = args[1];
                        boolean success = manager.deleteTopic(name);
                        System.out.println(success ? "Topic deleted successfully" : "Failed to delete topic");
                    } else {
                        System.out.println("Usage: delete <name>");
                    }
                    break;
                    
                case "describe":
                    if (args.length >= 2) {
                        String name = args[1];
                        manager.printTopicInfo(name);
                    } else {
                        System.out.println("Usage: describe <name>");
                    }
                    break;
                    
                default:
                    System.out.println("Unknown command: " + command);
            }
            
        } catch (Exception e) {
            System.err.println("Error: " + e.getMessage());
        } finally {
            manager.close();
        }
    }
}