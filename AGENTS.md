# Working in kafka-poc

Use JDK 25, Maven 3.9+ and Docker with Compose v2 or newer. Run commands from the repository root.

- Run `mvn -B -ntp clean verify` before submitting. Integration tests start disposable brokers through Testcontainers.
- Keep the broker version in the integration tests aligned with Compose. Keep host listeners on loopback and JMX internal.
- Keep credentials and configuration values out of logs. Use synthetic message data for this demo.
- See [CONTRIBUTING.md](CONTRIBUTING.md) for the other checks. Never run the reset script against data you want to keep.
