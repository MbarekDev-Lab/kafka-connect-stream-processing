package org.mbarek.kafkaplaygroung.day03;



/**
 * Consumer-group rebalance.
 *
 * <p>Run each nested {@code main} in a separate JVM. Every JVM joins the same
 * Kafka consumer group and uses a unique static member ID. With three active
 * consumers and three partitions, Kafka normally assigns one partition to each
 * consumer.
 *
 * <p>When one consumer joins or leaves, Kafka rebalances the group. The
 * cooperative sticky assignor keeps unaffected partitions assigned and revokes
 * only partitions that must move.
 *
 * <p>Static membership keeps an instance's group membership for
 * {@code session.timeout.ms} after a restart or temporary disconnect. During
 * that period, its partitions may remain assigned. Production applications
 * should choose an assignment strategy, shutdown behavior, processing
 * guarantees, and offset commit strategy based on their failure and latency
 * requirements.
 *
 * <p>Each holder supplies a different instance identifier: {@code 1},
 * {@code 2}, and {@code 3}. The consumer prefixes these values with
 * {@code consumer-}, producing unique static group IDs.
 */
public class Day03KafkaConsumerGroup {

    private static class ConsumerGroupHolder1 {

        public static void main(String[] args) {
            // Stage 1 - Consumer 1 starts alone:
            // It receives all three partitions: [0, 1, 2].
            //
            // Stage 2 - Consumer 2 starts:
            // Kafka rebalances the group. CooperativeStickyAssignor keeps
            // Consumer 1's existing partitions where possible and moves only
            // the partition needed to balance the two consumers.
            //
            // Stage 3 - Consumer 3 starts:
            // Kafka rebalances again. Only the partition that must move is
            // revoked; unaffected partitions remain with their current consumer.
            Day03KafkaConsumer.start("1");

        }
    }

    private static class ConsumerGroupHolder2 {

        public static void main(String[] args) {
            // Stage 2 - Consumer 2 joins the group:
            // It receives only the partition needed to balance the group.
            //
            // Stage 3 - Consumer 3 joins the group:
            // Only the partition that must move is revoked. Other assignments
            // remain unchanged.
            Day03KafkaConsumer.start("2");

        }
    }

    private static class ConsumerGroupHolder3 {

        public static void main(String[] args) {
            // Stage 3 - Consumer 3 joins the group:
            // The new member triggers a rebalance for the group. Cooperative
            // assignment limits the revoke to partitions that must move.
            //
            // Final assignment with three consumers and three partitions:
            // one partition per consumer. The exact partition-to-consumer mapping
            // is decided by Kafka and is not guaranteed by this example.
            //
            // In production, choose the assignment strategy and shutdown behavior
            // according to the application's availability and processing guarantees.
            Day03KafkaConsumer.start("3");

        }
    }
}
