# Day 04: Kafka KRaft Cluster Reference

This directory contains a three-node Apache Kafka cluster experiment using
KRaft mode. It demonstrates broker replication, controller quorum, listener
separation, external host access, and Kafka listener security protocols.

The cluster does not use ZooKeeper.

## Architecture

```text
                         Producer / Consumer
                                  |
                     Host external listeners
              localhost:8081    localhost:8082    localhost:8083
                       |              |              |
                     kafka1         kafka2         kafka3
                       \              |              /
                        Docker internal network
                          INTERNAL://:9092
                                  |
                         Broker replication
                                  |
                     Controller quorum on :9093
                     1@kafka1  2@kafka2  3@kafka3
```

Each container is configured with both Kafka roles:

```properties
process.roles=broker,controller
```

Consequently, each node can:

- store partition replicas as a broker;
- participate in broker-to-broker traffic;
- participate in Raft metadata consensus as a controller;
- serve as the active or standby controller member.

The cluster has three broker/controller nodes:

| Node | Container | Node ID | External host port | Internal port |
|---|---|---:|---:|---:|
| kafka1 | `kafka1` | 1 | 8081 | 9092 |
| kafka2 | `kafka2` | 2 | 8082 | 9092 |
| kafka3 | `kafka3` | 3 | 8083 | 9092 |

All controller nodes use port `9093`. The controller port is only an internal
Docker-network listener and is not published in `docker-compose.yml`.

## Files

- `docker-compose.yml`
  - Starts three Kafka containers.
  - Maps one external host port per broker.
  - Mounts a broker-specific server properties file.
  - Mounts a broker-specific Kafka data directory.
- `properties/server1.properties`
  - Broker/controller configuration for node 1.
- `properties/server2.properties`
  - Broker/controller configuration for node 2.
- `properties/server3.properties`
  - Broker/controller configuration for node 3.
- `data/broker1`, `data/broker2`, `data/broker3`
  - Separate Kafka log-storage directories for the nodes.

## KRaft quorum

The controller quorum is defined in every broker properties file:

```properties
controller.quorum.voters=1@kafka1:9093,2@kafka2:9093,3@kafka3:9093
```

`node.id` identifies the broker in this quorum.

The controller quorum requires a majority:

| Cluster state | Controller quorum |
|---|---|
| 3 nodes available | Available |
| 1 node unavailable | Available |
| 2 nodes unavailable | Unavailable |

The availability threshold is the majority of the voter set, not the majority
of the application replicas. With three voters, two votes are required.

Broker data and controller metadata use separate logical roles but share the
`log.dirs` storage location:

```properties
log.dirs=/tmp/kafka-logs
```

Every container must therefore use independent storage. Docker Compose mounts
different host directories for broker 1, broker 2, and broker 3.

## Listener model

Kafka listeners are named network endpoints. The selected names are:

```properties
listeners=INTERNAL://:9092,CONTROLLER://:9093,EXTERNAL://:8081
```

The listener roles are:

| Listener | Purpose | Reachable from |
|---|---|---|
| `INTERNAL` | Broker replication and internal Kafka traffic | Docker network |
| `CONTROLLER` | Raft controller communication | Docker network |
| `EXTERNAL` | Producer and consumer clients on the host | Host machine |

The listener names do not imply a security protocol. The security protocol is
selected separately:

```properties
listener.security.protocol.map=CONTROLLER:PLAINTEXT,INTERNAL:...,EXTERNAL:...
```

### INTERNAL listener

The internal listener is selected for broker-to-broker communication:

```properties
inter.broker.listener.name=INTERNAL
```

Containers advertise their internal Docker DNS names:

```properties
# kafka1
advertised.listeners=INTERNAL://kafka1:9092,EXTERNAL://localhost:8081

# kafka2
advertised.listeners=INTERNAL://kafka2:9092,EXTERNAL://localhost:8082

# kafka3
advertised.listeners=INTERNAL://kafka3:9092,EXTERNAL://localhost:8083
```

An application running inside the Docker network should use the internal
advertised addresses:

```text
kafka1:9092,kafka2:9092,kafka3:9092
```

An application running on the host should not use `kafka1:9092`, `kafka2:9092`,
or `kafka3:9093`. Docker DNS is available to containers, not normally to the
macOS host process.

### CONTROLLER listener

The controller listener is named `CONTROLLER` and uses the controller protocol:

```properties
controller.listener.names=CONTROLLER
listeners=CONTROLLER://:9093
listener.security.protocol.map=CONTROLLER:PLAINTEXT
```

The controller quorum advertises port `9093` in:

```properties
controller.quorum.voters=1@kafka1:9093,2@kafka2:9093,3@kafka3:9093
```

In this experiment, controller traffic uses `PLAINTEXT`. Controller listeners
are not published to the host by Compose.

### EXTERNAL listener

The external listener gives host applications one network entry point per
broker:

| Broker | Host bootstrap port |
|---|---|
| kafka1 | `localhost:8081` |
| kafka2 | `localhost:8082` |
| kafka3 | `localhost:8083` |

A host bootstrap string can be:

```text
localhost:8081,localhost:8082,localhost:8083
```

Kafka clients then use metadata to discover the remaining external listeners.
The external listener currently uses `PLAINTEXT`.

The following text in `server1.properties` is not an active configuration:

```properties
EXTERNAL:SSL
```

Changing the protocol requires an actual listener security mapping entry:

```properties
listener.security.protocol.map=CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:SSL
```

It also requires valid keystore, truststore, and certificate configuration.

## Security protocols

Kafka supports these common listener security protocols:

| Protocol | Encrypts traffic | Authenticates clients |
|---|---|---|
| `PLAINTEXT` | No | No |
| `SSL` | Yes | Usually certificate-based |
| `SASL_PLAINTEXT` | No | Yes |
| `SASL_SSL` | Yes | Yes |

They are selected by `listener.security.protocol.map`, for example:

```properties
listener.security.protocol.map=CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:SSL
```

Plaintext is suitable for an isolated local learning cluster. It is not
suitable for an Internet-facing or untrusted network.

SASL and SSL configuration is separate from the listener name. Defining
`EXTERNAL:SSL` or `INTERNAL:SASL_SSL` without certificates or SASL identities
does not create a working secure connection.

## Replication and availability

The internal offset topic is configured with three replicas:

```properties
offsets.topic.replication.factor=3
```

This protects `__consumer_offsets` from a single broker loss.

The example does not explicitly set:

```properties
default.replication.factor
transaction.state.log.replication.factor
transaction.state.log.min.isr
min.insync.replicas
```

For a durable three-broker learning cluster, explicit topic settings are
recommended:

```properties
default.replication.factor=3
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
min.insync.replicas=2
```

Create a topic with three replicas explicitly:

```bash
docker exec kafka1 \
  /kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic orders \
  --partitions 3 \
  --replication-factor 3
```

Describe the topic:

```bash
docker exec kafka1 \
  /kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --describe
```

With three replicas, a partition can tolerate one unavailable replica while
preserving the leader. At minimum ISR 2, writes require at least two in-sync
replicas before a successful acknowledgement.

## Topic creation policy

All three nodes disable automatic topic creation:

```properties
auto.create.topics.enable=false
```

This is deliberate for controlled environments: a producer or consumer typo
does not create an unintended topic.

Create every topic explicitly before publishing or consuming:

```bash
docker exec kafka1 \
  /kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic orders \
  --partitions 3 \
  --replication-factor 3
```

List topics:

```bash
docker exec kafka1 \
  /kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --list
```

## Build and start the cluster

The Compose file refers to the image `test-service01/kafka`. Build that image
from the repository's custom Kafka image definition before starting the cluster.
Run this from the repository root:

```bash
cd /Users/benraiss/Work/kafka-connect-stream-processing
docker build -t test-service01/kafka:latest \
  -f setup/image/DockerFile \
  setup/image
```

The final argument, `setup/image`, is the Docker build context. It contains both
the Dockerfile and `start.sh`, which the Dockerfile copies into the image.

The image build output should finish successfully and include a line similar to:

```text
 naming to docker.io/test-service01/kafka:latest
```

The `WorkdirRelativePath` warning is informational for this image build. It
does not cause the build to fail.

Start the cluster from its Compose directory:

```bash
cd /Users/benraiss/Work/kafka-connect-stream-processing/kafka-connect-enterprise-integration/src/main/java/org/mbarek/kafkaplaygroung/day04/kafka_cluster
docker compose up -d
docker compose ps
```

The Compose file is named `docker-compose.yml` (with the `.yml` extension).
Make edits to that file; creating or editing `docker-compose.yaml` does not
change the file Compose selected in this project.

The observed startup output showed:

```text
Container kafka1 Started
Container kafka2 Started
Container kafka3 Started
```

and all three containers listed as `Up`. The warning that the Compose `version`
field is obsolete is informational; Compose ignores that field. Container
status `Up` only confirms that the containers are running, not that the KRaft
quorum and broker listeners are ready. Use the quorum checks in
[Cluster validation](#cluster-validation) before treating the cluster as ready.

### Check host processes versus Docker containers

The macOS `ps` command lists host processes. Kafka runs inside Docker containers
in this setup, so this command does not show the broker processes inside those
containers:

```bash
ps -a | grep kafka
```

Seeing only the `grep` process is expected. Use Docker commands to inspect the
containerized brokers:

```bash
docker ps -a | grep '[k]afka'
```

For only the services in this Day 4 Compose project, use:

```bash
docker compose ps -a
```

Interpret the `STATUS` column:

- `Up` means the container process is running. It does not by itself prove the
  Kafka broker or KRaft quorum is ready.
- `Exited (0)` means the container process exited successfully; Kafka brokers
  are expected to remain running, so an exited broker still needs investigation.
- `Exited (1)` means the container process failed. Read its logs to find the
  startup error:

  ```bash
  docker logs --tail 100 kafka1
  ```

  Or view logs for the Compose service:

  ```bash
  docker compose logs --tail 100 kafka1
  ```

In the recorded run, `kafka1` was `Exited (1)` while `kafka2` and `kafka3` were
`Up`. This means the cluster is degraded and kafka1's logs should be checked.
Two of the three controllers may still form a quorum, but confirm that with the
KRaft quorum validation commands below rather than assuming it is healthy.

If Compose reports that it cannot pull `test-service01/kafka`, build the image
first using the command above. If you change the Dockerfile or `start.sh`, rebuild
the image before recreating the containers:

```bash
docker compose up -d --build
```

Stop the cluster:

```bash
docker compose down
```

Remove containers and local volume contents:

```bash
docker compose down -v
```

Use the final command carefully because it removes persistent broker data.

## Cluster validation

### 1. Verify container state

```bash
docker compose ps
docker logs kafka1
docker logs kafka2
docker logs kafka3
```

### 2. Verify controller and broker readiness

```bash
docker exec kafka1 \
  /kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server localhost:9092 \
  describe \
  --status
```

For detailed quorum membership:

```bash
docker exec kafka1 \
  /kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server localhost:9092 \
  describe \
  --replication
```

### 3. List topics

```bash
docker exec kafka1 \
  /kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --list
```

### 4. Produce a test record

```bash
docker exec -it kafka1 \
  /kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders
```

Enter one message per line and press `Ctrl+D` to stop the producer.

### 5. Consume from the beginning

```bash
docker exec -it kafka1 \
  /kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --from-beginning
```

Press `Ctrl+C` to stop the consumer.

## Current configuration issues

The cluster should not be started without resolving these issues.

### 1. The INTERNAL listener uses inconsistent protocols

The selected protocol for node 1 differs from nodes 2 and 3:

```text
kafka1: INTERNAL=SASL_SSL
kafka2: INTERNAL=PLAINTEXT
kafka3: INTERNAL=PLAINTEXT
```

All nodes must map `INTERNAL` to the same protocol.

For the current local learning cluster, use in every properties file:

```properties
listener.security.protocol.map=CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT
inter.broker.listener.name=INTERNAL
```

For a real secure deployment, configure one consistent protocol such as
`INTERNAL:SASL_SSL` on every node, together with SSL and SASL settings.

### 2. The Docker image name must exist

The Compose file uses:

```yaml
image: test-service01/kafka
```

Docker must either find this image locally or pull it from a registry.
Build and tag the repository's Kafka image using an existing Docker context,
or replace this reference with the image that will be used.

The repository's custom image setup is in
[setup/image/](/Users/benraiss/Work/kafka-connect-stream-processing/setup/image).

### 3. The cluster ID must be valid and consistent

Every container receives `KAFKA_CLUSTER_ID=TestCluster`.

All nodes must belong to the same KRaft metadata cluster. The existing
startup script formats storage by passing the cluster ID to Kafka.

For the custom image:

```bash
docker exec kafka1 \
  /kafka/bin/kafka-storage.sh random-uuid
```

Use the generated UUID as `KAFKA_CLUSTER_ID` for every node.

Do not change the cluster ID after a node has been formatted without deliberately
clearing and reformatting its storage.

### 4. No health checks or startup ordering exist

The Compose file starts all three containers but does not verify that a node:

- is formatted;
- has joined the quorum;
- has started its broker listeners;
- can create topics.

Add health checks or an initialization service before using this cluster in
automation.

### 5. External ports do not publish broker port 9092

The compose file publishes the external listener ports:

```text
8081, 8082, 8083
```

Port `9092` is used internally for `INTERNAL://:9092`. A host client is
expected to bootstrap through ports `8081`, `8082`, or `8083`.

## Port and protocol reference

| Use | Address | Protocol in current files |
|---|---|---|
| Host to kafka1 | `localhost:8081` | `PLAINTEXT` |
| Host to kafka2 | `localhost:8082` | `PLAINTEXT` |
| Host to kafka3 | `localhost:8083` | `PLAINTEXT` |
| Broker traffic | `kafka1:9092` | Inconsistent: SASL_SSL/PLAINTEXT |
| Broker traffic | `kafka2:9092` | `PLAINTEXT` |
| Broker traffic | `kafka3:9092` | `PLAINTEXT` |
| Controller quorum | `kafka1:9093`, `kafka2:9093`, `kafka3:9093` | `PLAINTEXT` |

## Recommended final configuration

For a local three-node development environment:

```properties
process.roles=broker,controller
listeners=INTERNAL://:9092,CONTROLLER://:9093,EXTERNAL://:8081
controller.listener.names=CONTROLLER
inter.broker.listener.name=INTERNAL
advertised.listeners=INTERNAL://kafka1:9092,EXTERNAL://localhost:8081
controller.quorum.voters=1@kafka1:9093,2@kafka2:9093,3@kafka3:9093

listener.security.protocol.map=CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT
auto.create.topics.enable=false

default.replication.factor=3
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2

log.dirs=/tmp/kafka-logs
```

Apply the node-specific values consistently:

```text
kafka1: node.id=1, external port 8081, internal DNS kafka1
kafka2: node.id=2, external port 8082, internal DNS kafka2
kafka3: node.id=3, external port 8083, internal DNS kafka3
```

This configuration provides a working learning cluster with a three-node
controller quorum, three-broker partition replication, and separate external
and internal listener paths.
