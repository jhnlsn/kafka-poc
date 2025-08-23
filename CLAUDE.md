# Claude Setup Instructions

This file provides context and instructions for Claude when working on this Kafka POC project.

## Project Overview
This is a Kafka proof-of-concept application demonstrating producer/consumer patterns with configurable settings, running on a multi-broker KRaft cluster via Docker.

## Development Guidelines

### When to Ask Questions
Before making assumptions, ask the user to clarify:

1. **Java Version Preferences**:
   - "Which Java version should I target? (11, 17, 21)"
   - "Do you prefer specific Maven dependencies or versions?"

2. **Kafka Configuration**:
   - "What Kafka version should I use? (3.7.x latest recommended for KRaft)"
   - "How many brokers do you want in the cluster? (default: 3)"
   - "What should be the default topic configuration? (partitions, replication factor)"

3. **Message Format**:
   - "What message format should the producer generate? (simple text, JSON, custom objects)"
   - "Should messages include timestamps, IDs, or other metadata?"

4. **Performance Testing**:
   - "What performance metrics matter most? (throughput, latency, both)"
   - "Should I include JMX metrics exposure?"

5. **Development Environment**:
   - "Do you want IntelliJ IDEA specific files (.idea/) in .gitignore?"
   - "Should I include VS Code Java settings?"

### Project Structure Assumptions
- Using Maven for dependency management
- Standard Java package structure: `com.example.kafka`
- Properties files for configuration management
- Separate producer/consumer applications
- Docker Compose for infrastructure
- When topics need to be created, put them into the create-topics.sh script

### Build and Test Commands
When implementing, I should ask:
- "What's your preferred way to run tests? (mvn test, specific test runner)"
- "Should I include integration tests that require Docker?"
- "What's your preferred logging level for development?"

### Docker Considerations
Before creating Docker Compose:
- "Do you have any port preferences for Kafka brokers? (default: 9092, 9093, 9094)"
- "Should I include any monitoring tools? (Kafka UI, AKHQ, etc.)"
- "Do you want persistent volumes for Kafka data?"

### Code Style Preferences
I'll ask about:
- "Do you prefer any specific code formatting? (Google Style, etc.)"
- "Should I use any specific libraries? (slf4j for logging, jackson for JSON)"
- "Any naming conventions for classes/packages?"

## Implementation Order
1. Ask about environment and version preferences
2. Set up Docker Compose with KRaft
3. Create Maven project structure
4. Implement basic producer/consumer
5. Add configuration management
6. Create utility scripts
7. Add testing scenarios

## Commands to Remember
- Build: `mvn clean compile`
- Test: `mvn test`  
- Start Kafka: `docker-compose up -d`
- Clean: `mvn clean && docker-compose down -v`

## Environment Setup
- **Java Version**: 21 (latest LTS) - Install via SDKMAN for best experience
- **Kafka Version**: 3.7.1 (latest with KRaft support)
- **Maven**: 3.9.x
- macOS with Docker Desktop
- Default 3-broker setup (ports 9092, 9093, 9094)

## Java Installation (Recommended)
Use SDKMAN for clean Java version management:
```bash
# Install SDKMAN
curl -s "https://get.sdkman.io" | bash
source ~/.zshrc

# Install Java 21
sdk install java 21.0.4-tem
sdk use java 21.0.4-tem
sdk default java 21.0.4-tem
```

## Testing Strategy
Before implementing tests, clarify:
- Unit tests vs integration tests preference
- Test data management approach  
- CI/CD considerations