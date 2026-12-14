# Java Kafka Project Documentation

This guide documents the Java Kafka project and the Kafka workflow used to test it:

1. Build the Java project.
2. Start Docker Desktop and the Kafka container.
3. Create or verify the `order-events` topic.
4. Publish messages with the Kafka console producer.
5. Run the Java consumer and read the records.

The examples use macOS and the existing Kafka container named `kafka`.

## Project structure

```text
kafka-connect-stream-processing/
├── pom.xml
├── mvnw
├── mvnw.cmd
├── .mvn/
│   └── wrapper/
│       └── maven-wrapper.properties
├── kafka-connect-enterprise-integration/
│   ├── pom.xml
│   └── src/
│       └── main/
│           ├── java/
│           │   └── org/mbarek/kafkaplaygroung/
│           │       ├── KafkaplaygroundApplication.java
│           │       └── dayo1/
│           │           └── Day01KafkaConsumer.java
│           └── resources/
│               └── logback.xml
├── KAFKA_DOCUMENTATION.md
└── JAVA_KAFKA_PROJECT_DOCUMENTATION.md
```

The root project and `kafka-connect-enterprise-integration` are separate Maven projects. Build the integration module explicitly with the module POM.

## Build the Java project

From the repository root:

```bash
./mvnw -f kafka-connect-enterprise-integration/pom.xml clean compile
```

The module uses Java 21 source compatibility and pins Lombok to `1.18.48`.
The Maven build compiles the Java consumer and copies `logback.xml` to
`kafka-connect-enterprise-integration/target/classes`.

## Prerequisites

- Docker Desktop is installed.
- The Kafka container image `mbarek-streaming/kafka:3.8` is available locally.
- A container named `kafka` exists.
- Port `9092` is available on the host.

## 1. Navigate to the repository

```bash
cd /path/to/kafka-connect-stream-processing
```

List the directory contents to confirm the Kafka project is present:

```bash
ls
```

The repository should contain the Java project and Kafka setup files, including:

```text
pom.xml
mvnw
kafka-connect-enterprise-integration/
KAFKA_DOCUMENTATION.md
JAVA_KAFKA_PROJECT_DOCUMENTATION.md
setup/
```

## 2. Check Docker containers

```bash
docker ps -a
```

If Docker Desktop is not running, the command returns an error similar to:

```text
Cannot connect to the Docker daemon at unix:///Users/benraiss/.docker/run/docker.sock.
Is the docker daemon running?
```

### Start Docker Desktop

Start Docker Desktop from the Applications folder, or use:

```bash
open -a Docker
```

Wait until Docker Desktop has finished starting, then verify the daemon:

```bash
docker info
```

Run the container list again:

```bash
docker ps -a
```

Example output:

```text
CONTAINER ID   IMAGE                        COMMAND                  CREATED        STATUS                       PORTS                                         NAMES
2ac92d1b4584   mbarek-streaming/kafka:3.8   "/__cacert_entrypoin…"   44 hours ago   Exited (255) 3 minutes ago                                                 epic_shaw
e0e9a1fd54b4   mbarek-streaming/kafka:3.8   "/__cacert_entrypoin…"   2 days ago     Up 3 minutes                 0.0.0.0:9092->9092/tcp, [::]:9092->9092/tcp   kafka
```

The `kafka` container is the one used by this workflow. Its status is `Up`, and it publishes host port `9092`.

### Start the Kafka container if it is stopped

If the `kafka` container has an `Exited` status:

```bash
docker start kafka
```

Confirm that it is running:

```bash
docker ps --filter name=kafka
```

Do not run `docker start` for a container that is already running.

## 3. Open a shell in the Kafka container

```bash
docker exec -it kafka bash
```

The shell prompt is inside the container:

```text
root@e0e9a1fd54b4:/practice#
```

Navigate to the Kafka command-line tools:

```bash
cd /kafka/bin
```

All commands in the following sections run from `/kafka/bin` inside the container.

## 4. List Kafka topics

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Example result:

```text
__consumer_offsets
hello-world
order-event
test-topic-created
tutorial-topic
```

`__consumer_offsets` is an internal Kafka topic used to store consumer group offsets.

## 5. Delete topics

Topic deletion is destructive and cannot be undone. Confirm that the topic name is correct before running the command.

### Delete `hello-world`

```bash
kafka-topics.sh --bootstrap-server localhost:9092 \
  --topic hello-world \
  --delete
```

Verify the deletion:

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Expected result:

```text
__consumer_offsets
order-event
test-topic-created
tutorial-topic
```

### Delete `tutorial-topic`

```bash
kafka-topics.sh --bootstrap-server localhost:9092 \
  --topic tutorial-topic \
  --delete
```

Verify the deletion again:

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Expected result:

```text
__consumer_offsets
order-event
test-topic-created
```

## 6. Publish messages with the console producer

Start a producer for the `order-events` topic:

```bash
kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events
```

The producer displays a `>` prompt. Enter one message per line:

```text
>Order 1
>Order-2
>Order-3
>
```

Press `Ctrl+D` to stop the producer.

The producer sends each line as a separate Kafka record. The examples above create three records:

```text
Order 1
Order-2
Order-3
```

## 7. Run the Java consumer

Build the project and generate its runtime classpath:

```bash
./mvnw -f kafka-connect-enterprise-integration/pom.xml clean compile
./mvnw -f kafka-connect-enterprise-integration/pom.xml \
  dependency:build-classpath \
  -Dmdep.outputFile=target/classpath.txt
```

Run the consumer from the repository root:

```bash
java -cp "kafka-connect-enterprise-integration/target/classes:$(cat kafka-connect-enterprise-integration/target/classpath.txt)" \
  org.mbarek.kafkaplaygroung.dayo1.Day01KafkaConsumer
```

The consumer:

- Connects to `localhost:9092`.
- Uses consumer group `play-group--123`.
- Subscribes to `order-events`.
- Reads from the earliest available offset.
- Logs each record key and value.

Stop the consumer with `Ctrl+C`.

## Topic-name clarification

The topic list in the terminal example contains `order-event` (singular), while the producer command uses `order-events` (plural).

Kafka may automatically create `order-events` when the producer connects if:

- The broker allows automatic topic creation.
- The `order-events` topic does not already exist.

If automatic topic creation is disabled, the producer fails because `order-events` does not exist. In that case, create the topic explicitly before starting the producer:

```bash
kafka-topics.sh --bootstrap-server localhost:9092 \
  --topic order-events \
  --create \
  --partitions 1 \
  --replication-factor 1
```

Then verify the topic:

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Use one consistent topic name in the producer and consumer. The Java consumer in this project subscribes to `order-events`.

## Run Kafka commands without entering the container

The same topic-list command can be run from the host:

```bash
docker exec kafka /kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --list
```

This form is useful in scripts or when an interactive container shell is not needed.

## Troubleshooting

### `Cannot connect to the Docker daemon`

Docker Desktop is stopped or still starting.

1. Start Docker Desktop:

   ```bash
   open -a Docker
   ```

2. Wait for Docker Desktop to initialize.
3. Verify the daemon:

   ```bash
   docker info
   ```

### Kafka container is stopped

Check all containers:

```bash
docker ps -a
```

Start the Kafka container:

```bash
docker start kafka
```

Verify that port `9092` is mapped:

```bash
docker ps --filter name=kafka
```

### `docker exec` cannot find the Kafka CLI

The Kafka installation path in this container is `/kafka`, so the CLI is located at:

```text
/kafka/bin/kafka-topics.sh
```

Use the following host command if the interactive shell is unavailable:

```bash
docker exec kafka /kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --list
```

### Producer cannot find the topic

Confirm the exact topic name:

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Check for a spelling difference such as `order-event` versus `order-events`. Create the required topic explicitly if automatic topic creation is disabled.

### Port `9092` is already in use

Check which container is publishing the port:

```bash
docker ps --filter publish=9092
```

Stop the conflicting container or change the Kafka port mapping before starting another Kafka broker.

## Exit the container

To leave the container shell:

```bash
exit
```

The Kafka container continues running unless it is stopped explicitly.
