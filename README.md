# kafka-connect-stream-processing

A hands on Apache Kafka repository covering Kafka brokers, KRaft, Docker, topics, partitions, producers, consumers, Kafka Connect, stream processing, and event-driven microservices.

## Current scope

- Kafka 3.8.1 KRaft single-node setup
- Docker image and Docker Compose configuration
- Kafka CLI experiments
- Kafka topic and partition documentation
- Java Kafka consumer project

## Documentation

- [Kafka learning tutorial](KAFKA_DOCUMENTATION.md)
- [Java Kafka project guide](JAVA_KAFKA_PROJECT_DOCUMENTATION.md)
- [Day 04: three-node KRaft cluster reference](kafka-connect-enterprise-integration/src/main/java/org/mbarek/kafkaplaygroung/day04/kafka_cluster/README.md)
- [OrderStream Data Integration Platform](orderstream-data-integration-platform/README.md)
- [OrderStream enterprise architecture and study guide](orderstream-data-integration-platform/ENTERPRISE_ARCHITECTURE.md)

## Java Kafka project

The Java Maven project is located in `kafka-connect-enterprise-integration`.
It contains a Kafka consumer that subscribes to the `order-events` topic and
uses `localhost:9092`.

Build the module:

```bash
./mvnw -f kafka-connect-enterprise-integration/pom.xml clean compile
```

Run the consumer:

```bash
./mvnw -f kafka-connect-enterprise-integration/pom.xml \
  dependency:build-classpath \
  -Dmdep.outputFile=target/classpath.txt

java -cp "kafka-connect-enterprise-integration/target/classes:$(cat kafka-connect-enterprise-integration/target/classpath.txt)" \
  org.mbarek.kafkaplaygroung.dayo1.Day01KafkaConsumer
```

The Java project requires Java 21. The project pins Lombok to `1.18.48` for
compatibility with JDK 24-based IntelliJ compiler runs.
