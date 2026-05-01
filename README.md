# TP Kafka - Pipeline de Logs en Temps Réel 🚀

## 📋 Contexte

Pipeline centralisé d'agrégation des événements (VENTE, RETOUR, OUVERTURE) provenant de caisses POS (Point of Sale) distribuées dans plusieurs villes tunisiennes.

**Objectifs:**
1. ✅ Centraliser les événements dans un topic unique
2. ✅ Calculer le chiffre d'affaires en continu par ville
3. ✅ Détecter les retours anormaux (> 200 DT)

---

## 🏗️ Architecture

```
┌──────────────┐   ┌──────────────┐   ┌──────────────┐
│ Caisse POS 1 │   │ Caisse POS 2 │   │ Caisse POS 3 │
│ (Producer)   │   │ (Producer)   │   │ (Producer)   │
└──────┬───────┘   └──────┬───────┘   └──────┬───────┘
       │                  │                  │
       └───────────┬──────┴──────────────────┘
                   ▼
        ┌────────────────────┐
        │ Topic: pos-events  │ (4 partitions, clé = ville)
        └─────────┬──────────┘
                  │
     ┌────────────┴─────────────────────────────┐
     ▼                                          ▼
┌──────────────────┐              ┌────────────────────┐
│ChiffreAffaires   │              │DetecteurAnomalies  │
│(Consumer ca-1)   │              │(Consumer alerte-1) │
└──────────────────┘              └────────────────────┘
```

---

## 📦 Format des Messages

```json
{
  "type": "VENTE",
  "idCaisse": "CAISSE-TUNIS-03",
  "ville": "Tunis",
  "timestamp": "2026-04-28T14:35:12.402Z",
  "montant": 175.50,
  "produits": ["pain", "lait", "fromage"]
}
```

---

## 🛠️ Prérequis

- **Java**: OpenJDK 11+
- **Maven**: 3.6+
- **Kafka**: 3.0+
- **Zookeeper**: (démarré avec Kafka)

### Installation Kafka (Windows)

```powershell
# Télécharger Kafka
$KAFKA_VERSION = "3.6.0"
$SCALA_VERSION = "2.13"
Invoke-WebRequest -Uri "https://archive.apache.org/dist/kafka/$KAFKA_VERSION/kafka_${SCALA_VERSION}-${KAFKA_VERSION}.tgz" `
  -OutFile "kafka.tgz"

# Extraire
tar -xzf kafka.tgz -C "C:\"
```

---

## 🚀 Démarrage Rapide

### 1️⃣ Démarrer Kafka & Zookeeper

```powershell
# Terminal 1: Zookeeper
cd C:\kafka
.\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties

# Terminal 2: Broker Kafka
cd C:\kafka
.\bin\windows\kafka-server-start.bat .\config\server.properties
```

### 2️⃣ Créer les Topics

```powershell
cd C:\Users\idris\IdeaProjects\tp-kafka-java

# Via le script PowerShell
.\run.ps1 setup
```

**Ou manuellement:**

```powershell
# pos-events topic
kafka-topics --create `
  --bootstrap-server localhost:9092 `
  --topic pos-events `
  --partitions 4 `
  --replication-factor 1

# alertes-retours topic
kafka-topics --create `
  --bootstrap-server localhost:9092 `
  --topic alertes-retours `
  --partitions 1 `
  --replication-factor 1
```

### 3️⃣ Compiler le Projet

```powershell
cd C:\Users\idris\IdeaProjects\tp-kafka-java
mvn clean compile
```

### 4️⃣ Lancer les Composants

#### Terminal A: Producteur (Simulateur de caisse)

```powershell
mvn exec:java -Dexec.mainClass="tn.utm.kafka.SimulateurCaisse" -Dexec.args="CAISSE-TUNIS-01"

# Ou sans argument (ID auto-généré)
mvn exec:java -Dexec.mainClass="tn.utm.kafka.SimulateurCaisse"
```

#### Terminal B: Consumer (Chiffre d'affaires)

```powershell
mvn exec:java -Dexec.mainClass="tn.utm.kafka.ChiffreAffairesParVille"
```

#### Terminal C: Consumer (Détecteur d'anomalies)

```powershell
mvn exec:java -Dexec.mainClass="tn.utm.kafka.DetecteurAnomalies"
```

---

## 📊 Utilisation du Script PowerShell

```powershell
cd C:\Users\idris\IdeaProjects\tp-kafka-java

# Afficher l'aide
.\run.ps1

# Commandes disponibles
.\run.ps1 setup          # Créer les topics
.\run.ps1 build          # Compiler
.\run.ps1 sim CAISSE-001 # Démarrer producteur
.\run.ps1 ca             # Démarrer consumer CA
.\run.ps1 alerte         # Démarrer détecteur anomalies
.\run.ps1 topics         # Lister les topics
.\run.ps1 groups         # Lister les groupes
.\run.ps1 lag ca-1       # Afficher le LAG du groupe ca-1
```

---

## 🧪 Scénarios de Test

### Test 1: 1 Simulateur + 2 Consumers

```powershell
# Terminal 1
.\run.ps1 sim CAISSE-TUNIS-01

# Terminal 2
.\run.ps1 ca

# Terminal 3
.\run.ps1 alerte

# Observation:
# - Les événements sont centralisés
# - Le CA augmente avec les VENTE, diminue avec RETOUR
# - Les alertes s'affichent pour RETOUR > 200 DT
```

### Test 2: 2 Simulateurs Parallèles

```powershell
# Terminal 1 & 2 (dans des fenêtres différentes)
.\run.ps1 sim CAISSE-TUNIS-01
.\run.ps1 sim CAISSE-SOUSSE-02

# Terminal 3 & 4
.\run.ps1 ca
.\run.ps1 alerte

# Observer: Partitionnement par ville (clé = ville)
```

### Test 3: Rebalancing (3 Consumers même groupe)

```powershell
# Terminal 1: Simulateur
.\run.ps1 sim CAISSE-TUNIS-01

# Terminals 2, 3, 4: Consumers CA (même groupe)
.\run.ps1 ca
.\run.ps1 ca
.\run.ps1 ca

# Observer: Rebalancing lors du 2e et 3e consumer
```

### Test 4: Replay Après Arrêt

```powershell
# Démarrer consumer
.\run.ps1 ca

# Générer quelques messages (5-10 sec)
# Arrêter le consumer (Ctrl+C)
# Relancer le consumer
.\run.ps1 ca

# Observation: Messages rejoués depuis le dernier offset commité
```

### Test 5: Observer le LAG

```powershell
# Afficher le LAG en temps réel
.\run.ps1 lag ca-1

# Ou avec détail complet
kafka-consumer-groups --bootstrap-server localhost:9092 `
  --group ca-1 `
  --describe
```

---

## 📁 Fichiers du Projet

```
src/main/java/tn/utm/kafka/
├── PosEvent.java                    # Modèle des événements POS
├── SimulateurCaisse.java            # Producteur (KAFKA)
├── ChiffreAffairesParVille.java     # Consumer (CA par ville)
├── DetecteurAnomalies.java          # Consumer (Retours > 200 DT)
├── SimpleConsumer.java              # Existant
├── SimpleProducer.java              # Existant
└── ...
```

---

## 🔧 Configuration Kafka

### Producteur (SimulateurCaisse)

- `enable.idempotence=true` : Garantit pas de doublons
- `acks=all` : Tous les replicas doivent confirmer
- Clé = Ville (partitionnement)

### Consumers

- Groupe `ca-1` : ChiffreAffairesParVille
- Groupe `alerte-1` : DetecteurAnomalies
- `ENABLE_AUTO_COMMIT_CONFIG=false` : Commit manuel (fiabilité)
- `AUTO_OFFSET_RESET_CONFIG=earliest` : Rejouer depuis le début

---

## 📈 Métriques

### ChiffreAffairesParVille

- Affichage **toutes les 5 secondes**
- Calcul: `VENTE (+) + RETOUR (-)`
- Total par ville + TOTAL global

### DetecteurAnomalies

- Seuil: **200 DT**
- Action: Envoyer vers topic `alertes-retours`
- Affichage: Caisse, Ville, Montant, Timestamp

---

## 🚨 Schéma de Partitionnement

**Topic `pos-events` (4 partitions)**

```
Partition 0: Tunis
Partition 1: Sousse
Partition 2: Sfax
Partition 3: Bizerte/Gabès
```

*Partitionnement par ville (DefaultPartitioner)*

---

## 📝 Logs Recommandés

```bash
# Voir les logs en temps réel
kafka-console-consumer --topic pos-events `
  --from-beginning `
  --bootstrap-server localhost:9092

# Voir les alertes
kafka-console-consumer --topic alertes-retours `
  --from-beginning `
  --bootstrap-server localhost:9092
```

---

## ⚠️ Troubleshooting

### "Connection refused"
```powershell
# Vérifier que Kafka est démarré
netstat -an | Select-String 9092
```

### "Topic `pos-events` does not exist"
```powershell
# Créer le topic
.\run.ps1 setup
```

### Consumer lag trop élevé
```powershell
# Vérifier le LAG
.\run.ps1 lag ca-1

# Vérifier la vitesse de consommation
# Si trop lent, augmenter le batch size
```

---

## 📚 Documentation Kafka

- [Apache Kafka Docs](https://kafka.apache.org/documentation/)
- [Partitioning Strategy](https://kafka.apache.org/documentation/#producerconfigs_partitioner_class)
- [Consumer Groups](https://kafka.apache.org/documentation/#consumerconfigs)

---

## ✅ Checklist de Déploiement

- [ ] Kafka & Zookeeper démarrés
- [ ] Topics créés (`pos-events`, `alertes-retours`)
- [ ] Projet compilé (`mvn clean compile`)
- [ ] 1 Simulateur lancé
- [ ] 2 Consumers lancés
- [ ] Messages visibles dans les consoles
- [ ] LAG observé et < 100ms
- [ ] Alertes détectées pour RETOUR > 200 DT

---

**Auteur**: Mini-projet Kafka Java  
**Date**: Mai 2026  
**Framework**: Apache Kafka 3.9.0

