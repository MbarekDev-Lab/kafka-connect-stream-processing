package org.mbarek.kafkaplaygroung.day02;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.TimeUnit;

public class Day02KafkaProducer {
    private static final Logger log = LoggerFactory.getLogger(Day02KafkaProducer.class);

    public static void main(String[] args) {
        Properties props = new Properties();// Create a Properties object to hold the Kafka producer configuration
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);   // Create a Kafka producer with the specified properties
        try {
            for (int i = 0; i < 10; i++) {
                String key = "key-" + i;
                String value = "value-" + i;
                ProducerRecord<String, String> record =
                        new ProducerRecord<>("order-events", key, value);// Create a ProducerRecord with the topic name, key, and value

                producer.send(record, (metadata, exception) -> {// Send the record asynchronously and provide a callback to handle the response
                    if (exception != null) {
                        log.error("Error sending record with key {}: {}", key, exception.getMessage());
                    } else {
                        log.info("Record sent with key {} to partition {} with offset {}",
                                key, metadata.partition(), metadata.offset());
                    }
                });

                TimeUnit.SECONDS.sleep(1);
            }

            producer.flush(); // Ensure all records are sent before closing the producer
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("Producer interrupted while waiting between records", e);
        } finally {
            producer.close();// Close the producer to release resources
        }
    }
}
