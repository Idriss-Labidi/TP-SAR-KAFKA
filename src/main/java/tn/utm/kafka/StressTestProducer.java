package tn.utm.kafka;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

public class StressTestProducer {

    public static void main(String[] args) throws InterruptedException {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);

        AtomicInteger sent = new AtomicInteger(0);
        AtomicInteger errors = new AtomicInteger(0);
        int total = 1000;

        System.out.println("Envoi de " + total + " messages vers stress-test...");
        long start = System.currentTimeMillis();

        try (Producer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 1; i <= total; i++) {
                String key = "server-" + (i % 6); // 6 clés = 1 par partition
                String value = "{\"id\":" + i
                        + ",\"key\":\"" + key + "\""
                        + ",\"ts\":" + System.currentTimeMillis() + "}";

                ProducerRecord<String, String> record =
                        new ProducerRecord<>("stress-test", key, value);

                producer.send(record, (meta, ex) -> {
                    if (ex != null) {
                        errors.incrementAndGet();
                        System.err.println("Erreur: " + ex.getMessage());
                    } else {
                        sent.incrementAndGet();
                    }
                });

                // Petite pause pour simuler un flux réaliste
                if (i % 100 == 0) {
                    Thread.sleep(10);
                    System.out.println("  Envoyés: " + i + "/" + total);
                }
            }
            producer.flush();
        }

        long elapsed = System.currentTimeMillis() - start;
        System.out.println("\nTerminé en " + elapsed + " ms");
        System.out.println("Succès: " + sent.get() + " | Erreurs: " + errors.get());
        System.out.println("Débit: " + (sent.get() * 1000 / elapsed) + " msg/sec");
    }
}