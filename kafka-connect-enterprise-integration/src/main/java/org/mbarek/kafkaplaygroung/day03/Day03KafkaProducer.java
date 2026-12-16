package org.mbarek.kafkaplaygroung.day03;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.TimeUnit;

/**
 * Kafka producer lesson that sends 100 string records to the
 * {@code order-events} topic.
 *
 * <p>The producer sends records asynchronously. The callback reports the
 * destination partition and offset after Kafka accepts a record. A one-second
 * delay between sends makes the sequence easier to observe in the console.
 */
public class Day03KafkaProducer {
    private static final Logger log = LoggerFactory.getLogger(Day03KafkaProducer.class);

    /**
     * Configures a Kafka producer, sends records, and closes the producer
     * automatically when the method finishes.
     */
    public static void main(String[] args) {
         Properties props = new Properties();

        // Kafka uses this address to discover the broker and cluster metadata.
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");

        // Keys and values are Java Strings, so Kafka must serialize them to bytes.
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // try-with-resources closes the producer after the try block completes.
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < 100; i++) {
                String key = "key-" + i;
                String value = "value-" + i;

                // The key determines partition assignment; the value is the record payload.
                ProducerRecord<String, String> record =
                        new ProducerRecord<>("order-events", key, value);

                // send() is asynchronous. The callback runs when Kafka accepts or rejects
                // the record, and it is not executed on the current thread.
                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        log.error("Error sending record with key {}: {}", key, exception.getMessage());
                    } else {
                        log.info("Record sent with key {} to partition {} with offset {}",
                                key, metadata.partition(), metadata.offset());
                    }
                });

                // Slow the sequence so that partition and offset logs are easy to follow.
                TimeUnit.SECONDS.sleep(1);
            }

            // Wait until all asynchronous sends have completed before the producer closes.
            producer.flush();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("Producer interrupted while waiting between records", e);
        }
    }
}
