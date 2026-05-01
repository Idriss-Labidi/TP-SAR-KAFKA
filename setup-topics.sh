#!/bin/bash
# Script de création des topics Kafka

echo "📌 Création du topic pos-events (4 partitions, replication=1)..."
kafka-topics --create \
    --bootstrap-server localhost:9092 \
    --topic pos-events \
    --partitions 4 \
    --replication-factor 1 \
    --if-not-exists

echo "📌 Création du topic alertes-retours (1 partition)..."
kafka-topics --create \
    --bootstrap-server localhost:9092 \
    --topic alertes-retours \
    --partitions 1 \
    --replication-factor 1 \
    --if-not-exists

echo "📌 Vérification des topics..."
kafka-topics --list --bootstrap-server localhost:9092

echo "✅ Topics créés avec succès!"

