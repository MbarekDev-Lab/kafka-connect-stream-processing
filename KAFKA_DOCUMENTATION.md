# Kafka Learning Documentation

## Objective

This document records the Kafka learning session and covers:

- Running Kafka in a Docker container
- Connecting to Kafka from the host machine
- Listing available topics
- Describing a topic
- Producing and consuming records
- Working with partitions and consumer groups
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

## Topic commands

Run these commands from the Kafka container shell. They use `localhost:9092` because the Kafka broker is running in the same container as the command-line tools.

### Create `hello-world`

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --topic hello-world \
  --create
```

- `kafka-topics.sh` is the Kafka topic administration tool.
- `--bootstrap-server localhost:9092` identifies the broker to contact.
- `--topic hello-world` sets the topic name.
- `--create` creates the topic.
- With no partition or replication options, Kafka uses the broker's configured defaults.

### Create `order-events`

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --create
```

This creates a second topic using the broker's default partition count and replication factor.

### List topics

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --list
```

- `--list` prints every topic visible to the broker.
- The output normally includes `__consumer_offsets`, Kafka's internal consumer-offset topic, as well as user-created topics.

### Describe `order-events`

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --describe
```

- `--describe` displays topic metadata.
- The output shows the partition count, replication factor, partition leaders, replicas, and in-sync replicas.

### Create `order-events` with two partitions

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --create \
  --partitions 2
```

- `--partitions 2` requests two partitions for the new topic.
- This command is a separate creation scenario. It cannot create `order-events` with two partitions if the topic already exists from the previous create command.
- To demonstrate this command, delete `order-events` first, or use a different topic name such as `order-events-partitioned`.

## Producer and consumer commands

The producer and consumer commands are interactive. Run each command in a separate terminal or container shell.

### Produce records to `hello-world`

```bash
kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic hello-world
```

- `kafka-console-producer.sh` starts a console producer.
- `--bootstrap-server localhost:9092` identifies the broker.
- `--topic hello-world` selects the destination topic.
- Type a message and press Enter to send it.
- Press Ctrl+C to stop the producer.

### Consume records from `hello-world`

```bash
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic hello-world
```

- `kafka-console-consumer.sh` starts a console consumer.
- Without `--from-beginning`, the consumer starts at the current end of the topic and reads new records.
- Press Ctrl+C to stop the consumer.

### Consume existing and new records

```bash
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic hello-world \
  --from-beginning
```

- `--from-beginning` reads records from the earliest available offset.
- This option does not guarantee that every historical record remains available if retention has deleted older records.

### Display record offsets

```bash
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic hello-world \
  --property print.offset=true
```

- `--property print.offset=true` adds each record's offset to the console output.
- This consumer starts at the current end unless `--from-beginning` is also supplied.

### Limit records returned by each consumer poll

```bash
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic hello-world \
  --from-beginning \
  --consumer-property max.poll.records=2
```

`max.poll.records` is a Kafka consumer configuration property. It limits the maximum number of records returned by each `poll()` call.

- `--consumer-property` passes a consumer configuration to `kafka-console-consumer.sh`.
- `max.poll.records=2` allows at most two records to be returned by one poll call.
- This is a per-poll limit, not a total message limit.
- The consumer can continue polling and process additional records after the first two.
- The default value is `500`.
- A smaller value can make processing batches easier to observe, but it may increase the number of poll calls.

The `--property` option is different. It configures the console output formatter, while `--consumer-property` configures the Kafka consumer itself. For example:

- `--property print.offset=true` displays offsets.
- `--consumer-property max.poll.records=2` limits records returned by each poll.

### Session record: produce and consume `hello-world` messages

The following session demonstrates the complete producer-to-consumer workflow for the `hello-world` topic.

#### 1. Start the producer

```bash
kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic hello-world
```

The producer was started before the topic existed. Kafka returned a metadata warning:

```text
Error while fetching metadata ... {hello-world=UNKNOWN_TOPIC_OR_PARTITION}
```

This warning means that the broker did not yet know the topic. The broker subsequently created `hello-world`, and the producer continued accepting messages. Automatic topic creation depends on the broker's `auto.create.topics.enable` setting.

Messages were entered one line at a time. Pressing Enter sent each line as a separate Kafka record. Empty lines were also sent as records with empty values.

The producer was stopped with Ctrl+C.

#### 2. Consume existing records from the beginning

```bash
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic hello-world \
  --from-beginning
```

The consumer read the previously produced records and reported:

```text
Processed a total of 44 messages
```

The output included `Hello Kafka`, `This is my second message`, and the other messages entered in the producer session. Blank lines appeared for records whose values were empty.

#### 3. Test the offset property

The first attempt used a misspelled property:

```bash
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic hello-world \
  --property print.ofsett=true
```

`print.ofsett` is not a valid Kafka console-consumer property. It therefore did not print offsets. The command consumed only the two newly produced messages that were available at the time.

The correct property is `print.offset=true`.

#### 4. Print offsets without partition information

```bash
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic hello-world \
  --from-beginning \
  --property print.offset=true \
  --property print.partition=false
```

Representative output:

```text
Offset:0        Hello Kafka
Offset:1        This is my second message
Offset:2        This is my next msg
Offset:44       offset Nr
Offset:45       offset2
Offset:46       offset Nr 3
```

The complete run processed 47 messages:

```text
Processed a total of 47 messages
```

The output demonstrates:

- `Offset` is the record's position within a partition.
- Offsets start at `0` and increase for each record in that partition.
- `--from-beginning` reads retained records from the earliest available offset.
- `print.partition=false` hides the partition column while retaining offset output.
- A blank line in the output represents a record with an empty value.

#### 5. Use a producer timeout

The session also used:

```bash
kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic hello-world \
  --timeout=50
```

`--timeout=50` sets the asynchronous producer's maximum queue wait to 50 milliseconds. It controls how long a message can wait for a sufficient batch size; it does not control consumer offset display or the amount of time the producer remains open.

### Produce keyed records to `order-events`

```bash
kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --property parse.key=true \
  --property key.separator=:
```

- `parse.key=true` tells the producer to separate each input line into a key and a value.
- `key.separator=:` tells the producer to use `:` as the separator.
- A line such as `payment-101:completed` creates key `payment-101` and value `completed`.
- Records with the same key are sent to the same partition, which preserves their ordering within that partition.

### Consume keyed records with a consumer group

```bash
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --property print.key=true \
  --group payment-service
```

- `--property print.key=true` displays each record key before its value.
- `--group payment-service` assigns the consumer to the `payment-service` consumer group.
- Kafka stores this group's committed offsets.
- If the group has no prior committed offset, the consumer starts according to the broker's default auto-offset-reset policy, commonly `latest`.

## Current POC workflow: create and test `order-events`

The current POC Kafka container uses `apache/kafka:3.8.1`. Its Kafka CLI is
located at `/opt/kafka/bin`, not `/kafka/bin`.

Enter the running Kafka container:

```bash
docker exec -it kafka bash
cd /opt/kafka/bin
```

### Create a three-partition topic

```bash
./kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --create \
  --partitions 3
```

The output confirms that the topic was created:

```text
Created topic order-events.
```

The topic is created with a replication factor of 1 because the POC has a
single Kafka broker.

### List topics

```bash
./kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --list
```

The expected topic list includes:

```text
__consumer_offsets
_connect-configs
_connect-offsets
_connect-status
order-events
orders-server.public.orders
```

### Describe the topic

```bash
./kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --describe
```

The expected output shows three partitions and one replica for each partition:

```text
Topic: order-events     TopicId: Zh8D1mgnQ_26tdR_kQxfeg PartitionCount: 3       ReplicationFactor: 1Configs:
        Topic: order-events     Partition: 0    Leader: 1       Replicas: 1     Isr: 1  Elr:    LastKnownElr:
        Topic: order-events     Partition: 1    Leader: 1       Replicas: 1     Isr: 1  Elr:    LastKnownElr:
        Topic: order-events     Partition: 2    Leader: 1       Replicas: 1     Isr: 1  Elr:    LastKnownElr:
```

### Produce a test message

Start the console producer:

```bash
./kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events
```

Enter one message and press Enter:

```text
>order 1
```

Press `Ctrl+D` to stop the producer.

### Consume the message from the beginning

Start the console consumer:

```bash
./kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --from-beginning
```

The consumer prints the previously produced record:

```text
order 1
```

The final line reports the number of messages processed:

```text
Processed a total of 1 messages
```

Press `Ctrl+C` to stop the consumer.

If you are already inside the Kafka container, use `./kafka-topics.sh` or
`./kafka-console-*` because `/opt/kafka/bin` is not added to the container's
`PATH`. From the macOS host, use:

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --list
```

## Latest session review: `order-events`

This sequence records the commands used to create a topic, produce messages, consume them, and test a consumer group.

### Step 1: Enter the Kafka container

From the macOS host:

```bash
docker exec -it 2ac92d1b4584 bash
```

- `docker exec` runs a command inside an existing container.
- `-it` opens an interactive terminal.
- `2ac92d1b4584` is the container ID used in this session.
- `bash` starts a shell inside the container.

The container prompt changes to:

```text
root@2ac92d1b4584:/practice#
```

The container name can be used instead of the ID:

```bash
docker exec -it epic_shaw bash
```

### Step 2: Create `order-events`

Inside the container:

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic order-events
```

- `kafka-topics.sh` manages Kafka topics.
- `--bootstrap-server localhost:9092` connects to the broker.
- `--create` requests topic creation.
- `--topic order-events` names the topic.

The session output was:

```text
Created topic order-events.
```

If the topic already exists, Kafka reports an existing-topic error. Use `--list` or `--describe` instead of creating it again.

### Step 3: List topics

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --list
```

The session output showed:

```text
order-events
```

This confirms that the topic exists.

### Step 4: Start a producer

```bash
kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events
```

- `kafka-console-producer.sh` starts an interactive producer.
- `--topic order-events` sends input to the `order-events` topic.
- The `>` prompt means the producer is waiting for input.
- Each line entered and followed by Enter becomes a separate record.

The session entered:

```text
Order 1
Order 2
Order 3
Order 4
```

Press Ctrl+C to stop the producer and return to the container shell.

### Step 5: Consume the produced messages

In a separate container shell, run:

```bash
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events
```

The session output was:

```text
Order 1
Order 2
Order 3
Order 4
```

The consumer then reported:

```text
Processed a total of 4 messages
```

The command read the four records in this session. To guarantee that retained records are read from the earliest available offset, use `--from-beginning`.

To explicitly read retained records from the beginning:

```bash
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --from-beginning
```

### Step 6: Correct a misspelled consumer option

The session first used:

```bash
kafka-console-consumer.sh \
  --bootstap-server localhost:9092 \
  --topic order-events \
  --group payment-service
```

`--bootstap-server` is misspelled. Kafka did not recognize it and printed the command help.

The correct option is `--bootstrap-server`:

```bash
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --group payment-service
```

- `--group payment-service` assigns the consumer to the `payment-service` consumer group.
- Kafka commits offsets for this group.
- A group with no existing committed offset normally starts at the latest record unless `--from-beginning` is supplied.

To read existing records for the group from the beginning:

```bash
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --group payment-service \
  --from-beginning
```

### Step 7: Produce keyed records

The producer and consumer are separate commands. A producer creates records; a consumer reads them.

Start a keyed producer:

```bash
kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --property parse.key=true \
  --property key.separator=:
```

- `parse.key=true` enables key parsing.
- `key.separator=:` tells the producer to split input at `:`.
- An input line such as `payment-101:completed` creates key `payment-101` and value `completed`.

The producer prompt remains `>`. Press Ctrl+C to stop it.

### Step 8: Create `order-events` with two partitions

If `order-events` already exists, delete it first:

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --delete \
  --topic order-events
```

Then create the topic with two partitions:

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic order-events \
  --partitions 2
```

- `--partitions 2` creates two partitions.
- The replication factor uses the broker's default, which is `1` in this single-node setup.
- A topic cannot be created with `--create` if it already exists.

Verify the result:

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic order-events
```

### Step 9: Observe consumer-group offsets

The session used `payment-service` as a consumer group and tested both replay and new-message consumption.

To display keys and read from the beginning:

```bash
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --group payment-service \
  --from-beginning \
  --property print.key=true
```

The observed output was:

```text
1
2
3
4
^CProcessed a total of 0 messages
```

`print.key=true` requests key output. The session showed keys `1` through `4`. The reported processed count can differ from visible output depending on when the consumer is interrupted and how the formatter processes records.

For a consumer group that already has committed offsets, `--from-beginning` does not reset those offsets. Use `kafka-consumer-groups.sh --reset-offsets` to reset the group intentionally.

The same group was then used without `--from-beginning`:

```bash
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --group payment-service
```

The observed output was:

```text
ss
sssss
ssss
^CProcessed a total of 3 messages
```

This demonstrates that a consumer group resumes from its committed offset. Without `--from-beginning`, it does not necessarily replay every topic record.

### Step 10: Create `order-events` with three partitions

The session created `order-events` with three partitions:

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic order-events \
  --partitions 3
```

The output was:

```text
Created topic order-events.
```

This command succeeds only when `order-events` does not already exist. If the topic already exists, delete it first or use another topic name.

The consumer group was then started with `--from-beginning`:

```bash
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --group payment-service \
  --from-beginning
```

The observed output was:

```text
order1
order2
order4
^CProcessed a total of 3 messages
```

The group later consumed records without `--from-beginning`:

```bash
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --group payment-service
```

The session reported:

```text
Processed a total of 0 messages
```

This means no new records were available at the group's current committed position when the consumer was stopped.

### Step 11: Test replay after producing keyed records

The session started a consumer group with `--from-beginning` again:

```bash
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --group payment-service \
  --from-beginning
```

The observed output was:

```text
1
1
Order 1

payment-101:completed
^CProcessed a total of 3 messages
```

The output included records created by earlier producer sessions. A blank line represents an empty record value.

The next consumer run without `--from-beginning` read one newly available record:

```bash
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --group payment-service
```

The output was:

```text
ss
^CProcessed a total of 1 messages
```

This confirms that the group consumed one record after its current committed position.

### Step 12: Verify that the topic already has three partitions

The session attempted to alter `order-events` to three partitions:

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --alter \
  --topic order-events \
  --partitions 3
```

Kafka returned:

```text
Topic already has 3 partition(s).
```

This is an informational error. The topic already has three partitions, so no alteration is needed.

Kafka allows a topic's partition count to increase, but it cannot decrease the partition count.

### Step 13: Open a second shell from the host

The session tried to run Docker from inside the Kafka container:

```bash
docker exec -it 2ac92d1b4584 bash
```

The container returned:

```text
bash: docker: command not found
```

The Docker CLI is installed on the macOS host, not inside this Kafka container. Open a second terminal on the host and run the command there:

```bash
docker exec -it 2ac92d1b4584 bash
```

Do not run `docker exec` from inside the container itself.

### Step 14: Create a separate two-partition topic

The session created another topic for a separate two-partition example:

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic order-events-partitioned \
  --partitions 2
```

The output was:

```text
Created topic order-events-partitioned.
```

This topic is independent of `order-events` and has two partitions.

### Step 15: Produce keyed records

The session used the keyed producer:

```bash
kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --property parse.key=true \
  --property key.separator=:
```

The following key/value records were entered:

```text
1:order1
2:order2
3:order4
4:order5
5:order6
```

- The text before `:` is the record key.
- The text after `:` is the record value.
- Records with the same key are assigned to the same partition.
- Press Ctrl+C to stop the producer.

## Reset consumer offsets

Use `kafka-consumer-groups.sh` to change committed offsets for a consumer group. Replace `payment-service` with the actual group name.

Always run a dry run before applying a reset:

```bash
kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group payment-service \
  --topic order-events \
  --reset-offsets \
  --shift-by -3 \
  --dry-run
```

- `--group` selects the consumer group.
- `--topic` limits the reset to one topic.
- `--reset-offsets` requests an offset reset.
- `--shift-by -3` moves each partition's current offset backward by three records.
- `--dry-run` displays the proposed result without changing committed offsets.

Apply the reset only after reviewing the dry-run output:

```bash
kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group payment-service \
  --topic order-events \
  --reset-offsets \
  --shift-by -3 \
  --execute
```

- `--execute` applies the reset.
- The consumer group must be inactive before Kafka allows the reset.
- A reset can cause records to be processed again or can skip records, depending on the selected offset.

## Delete a consumer group

```bash
kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --delete \
  --group my-consumer-group
```

- `--delete` removes the selected consumer group.
- `--group` identifies the group to remove.
- The group must be inactive and must not have active consumers.
- Deleting a group removes its committed-offset information; it does not delete the topic or its records.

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
