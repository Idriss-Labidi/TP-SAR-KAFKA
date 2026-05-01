package tn.utm.kafka.logs_pipline;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

public class ChiffreAffairesParVille {
    private Map<String, Double> ca = new HashMap<>();
    private ObjectMapper mapper = new ObjectMapper();
    private Instant lastDisplay = Instant.now();

    public void start() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "ca-1");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // Commit MANUEL pour fiabilité
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        try (Consumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList("pos-events"));
            System.out.println("Consumer ChiffreAffaires (groupe: ca-1) démarré");

            while (true) {
                ConsumerRecords<String, String> records =
                    consumer.poll(Duration.ofMillis(500));

                for (ConsumerRecord<String, String> record : records) {
                    try {
                        // Désérialiser le JSON
                        PosEvent event = mapper.readValue(record.value(), PosEvent.class);

                        // Mettre à jour le CA
                        if ("VENTE".equals(event.getType())) {
                            ca.put(event.getVille(),
                                ca.getOrDefault(event.getVille(), 0.0) + event.getMontant());
                        } else if ("RETOUR".equals(event.getType())) {
                            ca.put(event.getVille(),
                                ca.getOrDefault(event.getVille(), 0.0) - event.getMontant());
                        }
                        // OUVERTURE : pas de CA modifié
                    } catch (Exception e) {
                        System.err.println("Erreur de désérialisation: " + e.getMessage());
                    }
                }

                // Commit synchrone après traitement
                if (!records.isEmpty()) {
                    consumer.commitSync();
                }

                // Affichage toutes les 5 secondes
                Instant now = Instant.now();
                if (lastDisplay.until(now, ChronoUnit.SECONDS) >= 5) {
                    displayCA();
                    lastDisplay = now;
                }
            }
        }
    }

    private void displayCA() {
        System.out.println("\n" + "=".repeat(50));
        System.out.println("Chiffre d'affaires par ville (groupe: ca-1)");
        System.out.println("=".repeat(50));

        if (ca.isEmpty()) {
            System.out.println("   Pas de données");
        } else {
            double total = 0;
            for (Map.Entry<String, Double> entry : ca.entrySet()) {
                System.out.printf("   %s: %.2f DT%n", entry.getKey(), entry.getValue());
                total += entry.getValue();
            }
            System.out.printf("   TOTAL: %.2f DT%n", total);
        }
        System.out.println("=".repeat(50) + "\n");
    }

    public static void main(String[] args) {
        ChiffreAffairesParVille consumer = new ChiffreAffairesParVille();
        consumer.start();
    }
}

