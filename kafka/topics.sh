#!/bin/bash
# Création du topic Kafka. Exécuter après le démarrage : bash kafka/topics.sh

echo "Attente que Kafka soit pret..."
sleep 10

echo "Creation du topic football_matches..."
docker exec kafka kafka-topics \
  --create \
  --topic football_matches \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists

echo "Topics disponibles :"
docker exec kafka kafka-topics \
  --list \
  --bootstrap-server localhost:9092

echo "Description du topic :"
docker exec kafka kafka-topics \
  --describe \
  --topic football_matches \
  --bootstrap-server localhost:9092
