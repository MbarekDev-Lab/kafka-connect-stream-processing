package org.mbarek.kafkaplaygroung.day03;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.regex.Pattern;

public class Day03KafkaConsumer {

    private static final Logger log = LoggerFactory.getLogger(Day03KafkaConsumer.class);

    public static void start(String instanceId) {

        // Properties stores the Kafka client configuration used to create the consumer.
        Properties props = new Properties();

        // This is the initial broker address Kafka uses to discover the cluster.
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");

        // Consumers in the same group share partitions and committed offsets.
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "inventory-service");

        // Kafka stores keys and values as bytes; these deserializers convert them to
        // Strings.
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        // Manual commits let this application choose when a record is considered
        // processed.
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        // If this group has no committed offset, start with the oldest available
        // record.
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // Static membership lets Kafka recognize this consumer as the same member after
        // a restart.
        props.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, "consumer-" + instanceId);

        // The generic types describe the key and value types returned by the consumer.

        // Subscription lets Kafka assign this consumer one or more partitions of the
        // topic.

        // CooperativeStickyAssignor keeps unaffected partitions assigned during
        // a rebalance, so only partitions that must move are revoked.
        props.put(
                ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
                CooperativeStickyAssignor.class.getName()
        );

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Pattern.compile("order.*"));

            // A Kafka consumer must continuously poll to receive records and maintain its
            // group membership.
            while (true) {
                // Wait at most one second for a batch of records; an empty batch is valid.
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));

                // Process each record from the current poll before committing its offset.
                for (ConsumerRecord<String, String> record : records) {
                    log.info("Topic:{}, Key : {}, Value : {}", record.topic(), record.key(), record.value());

                    // Offsets belong to a topic partition, so both values identify the commit
                    // target.
                    TopicPartition topicPartition = new TopicPartition(record.topic(), record.partition());

                    // Kafka commits the next offset to read, so add one to the current record
                    // offset.
                    OffsetAndMetadata offsetAndMetadata = new OffsetAndMetadata(record.offset() + 1);

                    // Commit synchronously so the application waits for Kafka to acknowledge this
                    // position.
                    consumer.commitSync(Collections.singletonMap(topicPartition, offsetAndMetadata));
                }
            }
        } catch (Exception e) {
            // Log the exception so a Kafka or processing failure is visible.
            log.error("Error while consuming messages", e);
        } finally {
            // Release network resources and leave the consumer group when the application
            // exits.
            // consumer.close();
        }
    }

}
