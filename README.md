# kafka-demo

A small Spring Boot demo that runs an embedded Kafka (KRaft) broker and demonstrates producing/consuming multi-typed messages (with Avro types present). It's intended as a local/demo application to show Kafka producer/consumer patterns without requiring an external Kafka cluster.

## Features
This project demonstrates the following features and patterns. Each item includes where to find the implementation in the repository.

1. Embedded Kafka KRaft Broker (in-process)
   - Purpose: Run Kafka inside the application for local demos and CI-friendly tests.
   - Implementation: `src/main/java/com/example/kafka/KafkaApplication.java` (EmbeddedKafkaBrokerBootstrapper and `embeddedKafkaBroker` bean).
   - Library: `spring-kafka-test` (embedded broker classes).

2. Spring Boot + Spring Kafka integration
   - Purpose: Wire producers, consumers, and listener containers with Spring's auto-configuration.
   - Implementation: `src/main/resources/application.yml` (spring.kafka.* settings) and `src/main/java/com/example/kafka/config/` (Kafka config classes).

3. Avro schemas and generated classes (multi-typed messages)
   - Purpose: Use strongly-typed messages via Avro schemas.
   - Implementation: `src/main/avro/` (schema files) and `src/main/java/com/example/kafka/avro/` (generated classes). Producers/consumers reference these types.

4. Scheduled producer loop
   - Purpose: Periodically produce messages for demo purposes.
   - Implementation: `@EnableScheduling` in `KafkaApplication.java` and the scheduled send loop in `src/main/java/com/example/kafka/producer/MultiTypeProducer.java`.

5. Programmatic early bootstrap with BeanFactoryPostProcessor
   - Purpose: Ensure the embedded broker is started before Spring Kafka autoconfiguration reads bootstrap servers.
   - Implementation: `EmbeddedKafkaBrokerBootstrapper` in `KafkaApplication.java` implements `BeanFactoryPostProcessor` and sets the `embedded.kafka.brokers` system property.

6. Topic creation and Dead Letter Topic (DLT) demonstration
   - Purpose: Show topic creation and a DLT pattern for handling failed messages.
   - Implementation: The embedded broker is created with topic names in `KafkaApplication.java` (e.g., `"multi-type-topic"`, `"multi-type-topic.DLT"`); consumer error handling in `src/main/java/com/example/kafka/consumer/` may demonstrate DLT routing.

7. Logging with SLF4J
   - Purpose: Standard logging for broker lifecycle and message operations.
   - Implementation: Uses `org.slf4j.Logger` throughout (e.g., `KafkaApplication.java`).

8. Maven build + dependency management
   - Purpose: Build, package, and run the Spring Boot app.
   - Implementation: `pom.xml` — includes Spring Boot, Spring Kafka, Avro, and test dependencies.

9. Test-friendly setup
   - Purpose: Facilitate integration tests that run against an in-process broker.
   - Implementation: `spring-kafka-test` dependency in `pom.xml` and the embedded broker started at runtime.

10. Application configuration and placeholders
   - Purpose: Central place to configure Kafka bootstrap servers, serializers, and application properties.
   - Implementation: `src/main/resources/application.yml` or `application.properties` (uses `${embedded.kafka.brokers:localhost:9092}` placeholder).

## How to run (quick)
Requirements: JDK and Maven installed.

From a fresh clone:

```bash
# build
mvn package

# run in development
mvn spring-boot:run

# or run the built jar
java -jar target/*.jar
```

Notes:
- The app starts an embedded Kafka broker at runtime; no external Kafka is required for the demo.
- See `src/main/resources` for configuration and to change bootstrap servers if you want to point to an external Kafka cluster.

## Where to look next
- Application entry: `src/main/java/com/example/kafka/KafkaApplication.java`
- Producer example: `src/main/java/com/example/kafka/producer/MultiTypeProducer.java`
- Avro schemas: `src/main/avro/`
- Kafka config and consumers: `src/main/java/com/example/kafka/config/` and `src/main/java/com/example/kafka/consumer/`
- Build file: `pom.xml`

If you want, I can also:
- Expand this into a dedicated `docs/ARCHITECTURE.md` with diagrams and runtime flows.
- Add sample Avro payloads and example kafka-console-producer/consumer commands for manual testing.
