package tn.utm.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;

public class ProducerJson {
    public static void main(String[] args) {
        List<String> articles = Arrays.asList("Clavier", "Souris", "Ecran");
        Commande commande = new Commande(
                "cmd-007",
                LocalDate.now().toString(),
                articles,
                350.0
        );

        // Configuration du producteur
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                CommandeSerializer.class.getName());
        // Garanties de durabilité
        props.put(ProducerConfig.ACKS_CONFIG, "all"); // attend l'ack de tous les replicas
        props.put(ProducerConfig.RETRIES_CONFIG, 3); // 3 tentatives en cas d'échec
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true); // évite les doublons
        try (Producer<String, Commande> producer = new KafkaProducer<>(props)) {
            ProducerRecord<String, Commande> record =
                    new ProducerRecord<>("ventes", commande.getId(), commande);
            producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    System.err.println("Échec d'envoi : " + exception.getMessage());
                } else {
                    System.out.printf(
                            " Envoyé — partition=%d, offset=%d, key=%s, commande=%s%n",
                            metadata.partition(), metadata.offset(), commande.getId(), commande
                    );
                }
            });
            // flush() force l'envoi des messages bufferisés avant la fermeture
            producer.flush();
        }
    }
}
