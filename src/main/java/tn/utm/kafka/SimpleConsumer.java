package tn.utm.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
public class SimpleConsumer {

    public static void main(String[] args) {
        ObjectMapper mapper = new ObjectMapper();
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "groupe-java-1");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());
        // earliest = depuis le début (si aucun offset commité), latest = à partir de maintenant
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // Commit manuel (recommandé pour traitement fiable)
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        try (Consumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList("ventes"));
            System.out.println(" En attente de commandes... (Ctrl+C pour arrêter)");
            while (true) {
                ConsumerRecords<String, String> records =
                        consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : records) {
                    try {
                        Commande commande = mapper.readValue(record.value(), Commande.class);
                        System.out.printf(
                                "Commande reçue -> partition=%d, offset=%d, id=%s, date=%s, articles=%s, total=%.2f%n",
                                record.partition(),
                                record.offset(),
                                commande.getId(),
                                commande.getDate(),
                                commande.getArticles(),
                                commande.getTotal()
                        );
                    } catch (Exception e) {
                        System.err.printf(
                                "Impossible de désérialiser le message à la partition=%d, offset=%d : %s%n",
                                record.partition(), record.offset(), e.getMessage()
                        );
                    }
                }
                // Commit synchrone après traitement réussi
                if (!records.isEmpty()) {
                    consumer.commitSync();
                }
            }
        }
    }

}

