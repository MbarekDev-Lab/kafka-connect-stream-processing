# Kafka Learning Documentation

## Objective

This document records the Kafka learning session and covers:

- Running Kafka in a Docker container
- Connecting to Kafka from the host machine
- Listing available topics
- Describing a topic
- Understanding Kafka's single-node development environment

## Environment

The Kafka broker is running in Docker with this image:

```text
mbarek-streaming/kafka:3.8
```

The Kafka CLI distribution is located in the repository at:

```text
kafka_2.13-3.8.1/
```

The broker is available on the host at:

```text
localhost:9092
```

## Docker and Compose session workflow

The following workflow starts Docker Desktop, verifies the Docker engine, starts the Kafka container, and accesses the Kafka command-line tools.

### 1. Start Docker Desktop

On macOS, start Docker Desktop from the terminal:

```bash
open -a Docker
```

Wait until Docker Desktop reports that the engine is running.

### 2. Verify the Docker engine

```bash
docker info
docker context show
```

`docker info` should display a populated server section, including the Docker server version and container information. The active Docker context for Docker Desktop is normally:

```text
desktop-linux
```

If the context is not active, switch to it:

```bash
docker context use desktop-linux
```

### 3. Start the Kafka environment

The Compose file is located in `setup/compose`. Change to that directory before running Compose:

```bash
cd setup/compose
docker compose up
```

The legacy command is also supported:

```bash
docker-compose up
```

To run Compose from the repository root, specify the file explicitly:

```bash
docker compose -f setup/compose/docker-compose.yaml up
```

The Compose file starts the `kafka` container and maps host port `9092` to container port `9092`.

### 4. Check the running container

```bash
docker ps -a
```

The Kafka container should appear with the name `kafka`, the image `mbarek-streaming/kafka:3.8`, and port mapping `9092`.

### 5. Open a shell inside the Kafka container

```bash
docker exec -it kafka bash
```

The container shell is used for Kafka administration commands:

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --list
```

To leave the container shell, use:

```bash
exit
```

## Topic administration inside the container

Kafka topic commands require both a bootstrap server and one action. Common actions are `--create`, `--list`, `--describe`, and `--delete`.

### Create a topic

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic new-topic-created
```

The command creates the topic with Kafka's default partition count and replication factor.

To specify the partition count and replication factor explicitly:

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic new-topic-created \
  --partitions 1 \
  --replication-factor 1
```

### List topics

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --list
```

The output includes Kafka's internal `__consumer_offsets` topic and any user-created topics.

### Describe a topic

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic new-topic-created
```

### Delete a topic

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --delete \
  --topic new-topic-created
```

Topic deletion depends on the broker's deletion configuration. If deletion is disabled, the command may not remove the topic.

## Common errors and their causes

### Docker daemon is unavailable

Error:

```text
Cannot connect to the Docker daemon
```

This means the Docker CLI is installed, but the Docker engine is not running. Start Docker Desktop with:

```bash
open -a Docker
```

Wait for the engine to start, then rerun `docker info`.

### Compose cannot find a configuration file

Error:

```text
no configuration file provided: not found
```

Compose searches for `docker-compose.yaml` in the current directory. Change to `setup/compose`, or provide the file path explicitly:

```bash
docker compose -f setup/compose/docker-compose.yaml up
```

### Topic command has no action

Error:

```text
Command must include exactly one action
```

The topic command needs one action, such as `--create`, `--list`, `--describe`, or `--delete`. For example:

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic new-topic-created
```

### Compose reports that `version` is obsolete

Warning:

```text
the attribute `version` is obsolete
```

This warning is informational. Newer Compose releases ignore the top-level `version` field. It can be removed from `docker-compose.yaml` to eliminate the warning.

## 1. Check the running containers

Command:

```bash
docker container ps -a
```

Output:

```text
CONTAINER ID   IMAGE                        COMMAND                  CREATED         STATUS         PORTS                                         NAMES
e0e9a1fd54b4   mbarek-streaming/kafka:3.8   "/__cacert_entrypoin…"   4 minutes ago   Up 4 minutes   0.0.0.0:9092->9092/tcp, [::]:9092->9092/tcp   kafka
```

### What this output means

- `mbarek-streaming/kafka:3.8` is the Docker image used by the container.
- `kafka` is the container name.
- `Up 4 minutes` means the container is running.
- `0.0.0.0:9092->9092/tcp` means host port `9092` is forwarded to container port `9092`.
- `[::]:9092` is the IPv6 equivalent of the port mapping.
- The broker can therefore be reached from the host using `localhost:9092`.

## 2. Enter the Kafka distribution directory

From the repository root:

```bash
cd kafka_2.13-3.8.1
```

This directory contains the Kafka command-line tools, including `kafka-topics.sh`.

## 3. List Kafka topics

Command:

```bash
bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --list
```

Output:

```text
__consumer_offsets
tutorial-topic
```

### What this output means

- `tutorial-topic` is the user-created topic.
- `__consumer_offsets` is an internal Kafka topic.
- Kafka uses `__consumer_offsets` to store committed consumer-group offsets.
- Seeing `__consumer_offsets` is normal and does not indicate a problem.

## 4. Describe the tutorial topic

Command:

```bash
bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic tutorial-topic
```

Output:

```text
Topic: tutorial-topic   TopicId: bEyHoSRRR7mo0pKBDi0NsA PartitionCount: 1       ReplicationFactor: 1    Configs:
        Topic: tutorial-topic   Partition: 0    Leader: 1       Replicas: 1     Isr: 1  Elr:    LastKnownElr:
```

### What this output means

- `Topic: tutorial-topic` is the topic name.
- `TopicId` is Kafka's unique identifier for this topic.
- `PartitionCount: 1` means the topic has one partition.
- `ReplicationFactor: 1` means the topic has one copy of its data.
- `Partition: 0` is the topic's only partition.
- `Leader: 1` means broker ID `1` is the partition leader.
- `Replicas: 1` means broker ID `1` is the only replica.
- `Isr: 1` means broker ID `1` is the only in-sync replica.
- `Elr` and `LastKnownElr` are empty because this single-node development setup does not use eligible leader replicas.

## Key Kafka concepts learned

### Broker

A Kafka broker stores topic partitions and serves producer and consumer requests. In this setup, broker ID `1` is running inside the Docker container.

### Topic

A topic is a named stream or log of records. `tutorial-topic` is the topic created for this tutorial.

### Partition

A partition is an ordered append-only sequence of records within a topic. The tutorial topic currently has one partition, partition `0`.

### Partition leader

The partition leader handles writes and reads for that partition. Broker `1` is the leader because this cluster contains only one broker.

### Replica

A replica is a copy of a partition. The tutorial topic has replication factor `1`, so it has only one copy.

### ISR

ISR means in-sync replicas. Broker `1` is the only in-sync replica because it is the only broker.

### KRaft

This setup uses KRaft mode. KRaft provides Kafka metadata management without requiring Apache ZooKeeper.

## Current environment limitations

This is a learning and development environment:

- There is one broker.
- There is one controller/broker node.
- The replication factor is `1`.
- There is no redundant data copy.
- There is no high availability.
- The broker uses PLAINTEXT communication.
- There is no authentication or TLS.

This setup is useful for learning Kafka fundamentals, but it is not suitable for production.

## Current learning result

The environment is working because:

1. The Kafka container is running.
2. Host port `9092` is available.
3. The Kafka CLI can connect to `localhost:9092`.
4. Kafka lists both the internal and user-created topics.
5. `tutorial-topic` has one partition and one replica.

The next learning step is to produce records to `tutorial-topic` and consume those records with a Kafka consumer.
