package tn.utm.kafka;

import junit.framework.TestCase;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

public class CommandeSerializerTest extends TestCase {

    public void testSerializeCommandeToJson() {
        Commande commande = new Commande(
                "cmd-001",
                "2026-05-01",
                Arrays.asList("Livre", "Stylo"),
                42.5
        );

        try (CommandeSerializer serializer = new CommandeSerializer()) {
            byte[] bytes = serializer.serialize("ventes", commande);
            String json = new String(bytes, StandardCharsets.UTF_8);

            assertTrue(json.contains("\"id\":\"cmd-001\""));
            assertTrue(json.contains("\"date\":\"2026-05-01\""));
            assertTrue(json.contains("\"articles\":[\"Livre\",\"Stylo\"]"));
            assertTrue(json.contains("\"total\":42.5"));
        }
    }
}

