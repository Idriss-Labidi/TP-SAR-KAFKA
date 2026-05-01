package tn.utm.kafka;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import java.time.Duration;
import java.util.*;

public class LagMonitor {

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "perf-1");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        System.out.println("Consumer démarré — groupe: perf-1");
        System.out.println("Lecture du topic stress-test...\n");

        int processedTotal = 0;
        long lastReport = System.currentTimeMillis();

        try (Consumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList("stress-test"));

            while (true) {
                ConsumerRecords<String, String> records =
                        consumer.poll(Duration.ofMillis(500));

                processedTotal += records.count();

                // Afficher le LAG toutes les 5 secondes
                if (System.currentTimeMillis() - lastReport >= 5000) {
                    System.out.println("=== Rapport LAG ===");
                    Map<TopicPartition, Long> endOffsets =
                            consumer.endOffsets(consumer.assignment());

                    long totalLag = 0;
                    for (TopicPartition tp : consumer.assignment()) {
                        long currentOffset = consumer.position(tp);
                        long endOffset = endOffsets.getOrDefault(tp, 0L);
                        long lag = endOffset - currentOffset;
                        totalLag += lag;
                        System.out.printf("  Partition %d | position=%d | fin=%d | LAG=%d%n",
                                tp.partition(), currentOffset, endOffset, lag);
                    }
                    System.out.printf("  Total traités: %d | LAG total: %d%n\n",
                            processedTotal, totalLag);
                    lastReport = System.currentTimeMillis();
                }

                if (!records.isEmpty()) {
                    consumer.commitSync();
                }
            }
        }
    }
}