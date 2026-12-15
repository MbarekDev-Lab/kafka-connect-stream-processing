package org.mbarek.kafkaplaygroung.day03;



/**
 * Consumer-group rebalance.
 *
 * <p>Run each nested {@code main} in a separate JVM. Every JVM joins the same
 * Kafka consumer group and uses a unique static member ID. With three active
 * consumers and three partitions, Kafka normally assigns one partition to each
 * consumer.
 *
 * <p>When one consumer leaves, Kafka rebalances the remaining assignments.
 * With the eager assignment protocol, every consumer may revoke its assignments
 * before Kafka distributes them again. With cooperative rebalancing, only the
 * partitions affected by the change are revoked and reassigned.
 *
 * <p>Static membership keeps an instance's group membership for
 * {@code session.timeout.ms} after a restart or temporary disconnect. During
 * that period, its partitions may remain assigned. Production applications
 * should choose an assignment strategy, shutdown behavior, processing
 * guarantees, and offset commit strategy based on their failure and latency
 * requirements.
 *
 * <p>The current example passes {@code "1"} to every holder. That is useful
 * only for observing the rebalance sequence in the current code; a real
 * three-member static-group experiment requires a unique instance ID per JVM,
 * such as {@code consumer-1}, {@code consumer-2}, and {@code consumer-3}.
 */
public class Day03KafkaConsumerGroup {

    private static class ConsumerGroupHolder1 {

        public static void main(String[] args) {
            // Stage 1 - Consumer 1 starts alone:
            // It receives all three partitions: [0, 1, 2].
            //
            // Stage 2 - Consumer 2 starts:
            // Kafka rebalances the group. Consumer 1 keeps partitions [0, 1],
            // while Consumer 2 receives partition [2].
            //
            // Stage 3 - Consumer 3 starts:
            // Kafka rebalances again. Consumer 1 revokes [0, 1], then receives
            // only partition [0]. Consumer 2 and Consumer 3 receive the other
            // partitions in the final three-member assignment.
            Day03KafkaConsumer.start("1");

        }
    }

    private static class ConsumerGroupHolder2 {

        public static void main(String[] args) {
            // Stage 2 - Consumer 2 joins the group:
            // It receives partition [2], while Consumer 1 keeps [0, 1].
            //
            // Stage 3 - Consumer 3 joins the group:
            // Consumer 2 revokes partition [2], then receives partition [1].
            // This is an eager rebalance: Kafka may revoke assignments from
            // every consumer before creating the final assignment.
            Day03KafkaConsumer.start("1");

        }
    }

    private static class ConsumerGroupHolder3 {

        public static void main(String[] args) {
            // Stage 3 - Consumer 3 joins the group:
            // The new member triggers a rebalance for the complete group.
            // Every consumer can be affected because the eager assignor revokes
            // existing assignments before Kafka distributes partitions again.
            //
            // Final expected assignment with three consumers and three partitions:
            // Consumer 1 -> partition 0
            // Consumer 2 -> partition 1
            // Consumer 3 -> partition 2
            //
            // In production, choose the assignment strategy and shutdown behavior
            // according to the application's availability and processing guarantees.
            Day03KafkaConsumer.start("1");

        }
    }
}
