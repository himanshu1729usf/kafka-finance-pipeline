#!/bin/bash
# Creates topics with explicit partition counts.
# Run this AFTER docker-compose is up and healthy:
#   docker-compose up -d
#   ./docker/create_topics.sh

set -e

BROKER="localhost:9092"

echo "Creating topic: transactions (6 partitions)"
docker exec kafka kafka-topics --create \
  --bootstrap-server $BROKER \
  --topic transactions \
  --partitions 6 \
  --replication-factor 1 \
  --config retention.ms=604800000 \
  --if-not-exists

echo "Creating topic: transactions-dlq (1 partition - low volume)"
docker exec kafka kafka-topics --create \
  --bootstrap-server $BROKER \
  --topic transactions-dlq \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists

echo ""
echo "Topics created. Listing all topics:"
docker exec kafka kafka-topics --list --bootstrap-server $BROKER

echo ""
echo "Describing 'transactions' topic (note the 6 partitions):"
docker exec kafka kafka-topics --describe --bootstrap-server $BROKER --topic transactions
