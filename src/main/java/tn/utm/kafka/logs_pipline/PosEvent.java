package tn.utm.kafka.logs_pipline;

import java.util.List;

public class PosEvent {
    private String type;          // VENTE, RETOUR, OUVERTURE
    private String idCaisse;      // CAISSE-TUNIS-03
    private String ville;         // Tunis, Sousse, Sfax, Bizerte, Gabès
    private String timestamp;     // ISO-8601
    private double montant;       // 5 à 500 DT
    private List<String> produits; // optionnel

    // Constructeur vide (requis par Jackson)
    public PosEvent() {}

    // Constructeur complet
    public PosEvent(String type, String idCaisse, String ville,
                    String timestamp, double montant, List<String> produits) {
        this.type = type;
        this.idCaisse = idCaisse;
        this.ville = ville;
        this.timestamp = timestamp;
        this.montant = montant;
        this.produits = produits;
    }

    // Getters
    public String getType() { return type; }
    public String getIdCaisse() { return idCaisse; }
    public String getVille() { return ville; }
    public String getTimestamp() { return timestamp; }
    public double getMontant() { return montant; }
    public List<String> getProduits() { return produits; }

    // Setters
    public void setType(String type) { this.type = type; }
    public void setIdCaisse(String idCaisse) { this.idCaisse = idCaisse; }
    public void setVille(String ville) { this.ville = ville; }
    public void setTimestamp(String timestamp) { this.timestamp = timestamp; }
    public void setMontant(double montant) { this.montant = montant; }
    public void setProduits(List<String> produits) { this.produits = produits; }

    @Override
    public String toString() {
        return "PosEvent{" +
                "type='" + type + '\'' +
                ", idCaisse='" + idCaisse + '\'' +
                ", ville='" + ville + '\'' +
                ", timestamp='" + timestamp + '\'' +
                ", montant=" + montant +
                ", produits=" + produits +
                '}';
    }
}

