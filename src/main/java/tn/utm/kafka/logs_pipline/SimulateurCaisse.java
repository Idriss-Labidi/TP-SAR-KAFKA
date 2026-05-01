package tn.utm.kafka.logs_pipline;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Random;

public class SimulateurCaisse {
    private static final Random random = new Random();
    private static final String[] VILLES = {"Tunis", "Sousse", "Sfax", "Bizerte", "Gabès"};
    private static final String[] TYPES = {"VENTE", "RETOUR", "OUVERTURE"};
    private static final String[] PRODUITS_SAMPLE = {"pain", "lait", "fromage", "œuf", "beurre", "miel"};
    private static final ObjectMapper mapper = new ObjectMapper();

    private String idCaisse;
    private Producer<String, String> producer;

    public SimulateurCaisse(String idCaisse) {
        this.idCaisse = idCaisse;
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // Idempotence activée
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        // Tous les réplicas doivent confirmer
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        this.producer = new KafkaProducer<>(props);
    }

    public void start() {
        System.out.println("Simulateur caisse " + idCaisse + " démarré");
        try {
            while (true) {
                // Délai aléatoire 100-500 ms
                long delay = 100 + random.nextInt(401);
                Thread.sleep(delay);

                // Créer un événement
                PosEvent event = generateEvent();

                // Sérialiser en JSON
                String json = mapper.writeValueAsString(event);

                // Envoyer avec clé = ville (pour le partitionnement)
                ProducerRecord<String, String> record =
                    new ProducerRecord<>("pos-events", event.getVille(), json);

                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        System.err.println("Erreur d'envoi: " + exception.getMessage());
                    } else {
                        System.out.println(idCaisse + " → " + event.getType() +
                                         " (" + event.getVille() + ") partition=" + metadata.partition());
                    }
                });
            }
        } catch (InterruptedException | JsonProcessingException e) {
            System.out.println("Simulateur interrompu");
        } finally {
            producer.close();
        }
    }

    private PosEvent generateEvent() {
        String ville = VILLES[random.nextInt(VILLES.length)];
        String type = generateTypeWeighted();
        double montant = 5.0 + random.nextDouble() * 495; // 5-500 DT
        String timestamp = Instant.now().toString();

        List<String> produits = null;
        if ("VENTE".equals(type) || "RETOUR".equals(type)) {
            produits = generateProduits();
        }

        return new PosEvent(type, idCaisse, ville, timestamp, montant, produits);
    }

    private String generateTypeWeighted() {
        int rand = random.nextInt(100);
        if (rand < 70) return "VENTE";      // 70%
        if (rand < 80) return "RETOUR";     // 10%
        return "OUVERTURE";                  // 20%
    }

    private List<String> generateProduits() {
        List<String> produits = new ArrayList<>();
        int count = 1 + random.nextInt(4); // 1-4 produits
        for (int i = 0; i < count; i++) {
            produits.add(PRODUITS_SAMPLE[random.nextInt(PRODUITS_SAMPLE.length)]);
        }
        return produits;
    }

    public static void main(String[] args) {
        String idCaisse = args.length > 0 ? args[0] : ("CAISSE-TUNIS-" + (100 + random.nextInt(900)));
        SimulateurCaisse simulateur = new SimulateurCaisse(idCaisse);
        simulateur.start();
    }
}

