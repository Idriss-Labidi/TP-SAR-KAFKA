package tn.utm.kafka.logs_pipline;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class DetecteurAnomalies {
    private static final double SEUIL_RETOUR_ANORMAL = 200.0; // DT
    private ObjectMapper mapper = new ObjectMapper();
    private Producer<String, String> producer;

    public DetecteurAnomalies() {
        // Initialiser le producteur pour envoyer les alertes
        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.ACKS_CONFIG, "all");
        this.producer = new KafkaProducer<>(producerProps);
    }

    public void start() {
        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "alerte-1");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // Commit MANUEL
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        try (Consumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {
            consumer.subscribe(Collections.singletonList("pos-events"));
            System.out.println("🚨 Détecteur d'anomalies (groupe: alerte-1) démarré");

            while (true) {
                ConsumerRecords<String, String> records =
                    consumer.poll(Duration.ofMillis(500));

                for (ConsumerRecord<String, String> record : records) {
                    try {
                        PosEvent event = mapper.readValue(record.value(), PosEvent.class);

                        // Vérifier si c'est un retour anormal
                        if ("RETOUR".equals(event.getType()) && event.getMontant() > SEUIL_RETOUR_ANORMAL) {
                            onRetourAnormal(event);
                        }
                    } catch (Exception e) {
                        System.err.println("Erreur: " + e.getMessage());
                    }
                }

                // Commit synchrone
                if (!records.isEmpty()) {
                    consumer.commitSync();
                }
            }
        }
    }

    private void onRetourAnormal(PosEvent event) {
        System.out.println("\n🚨 ⚠️  ALERTE: Retour anormal détecté!");
        System.out.println("   Caisse: " + event.getIdCaisse());
        System.out.println("   Ville: " + event.getVille());
        System.out.println("   Montant: " + event.getMontant() + " DT (> " + SEUIL_RETOUR_ANORMAL + " DT)");
        System.out.println("   Timestamp: " + event.getTimestamp());

        // Envoyer dans le topic alertes-retours
        try {
            String json = mapper.writeValueAsString(event);
            ProducerRecord<String, String> record =
                new ProducerRecord<>("alertes-retours", event.getVille(), json);

            producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    System.err.println("Erreur d'envoi de l'alerte: " + exception.getMessage());
                } else {
                    System.out.println("Alerte envoyée à alertes-retours");
                }
            });
        } catch (Exception e) {
            System.err.println("Erreur lors de l'alerte: " + e.getMessage());
        }
    }

    public static void main(String[] args) {
        DetecteurAnomalies detector = new DetecteurAnomalies();
        detector.start();
    }
}

