#!/bin/bash

BOOTSTRAP_SERVER="kafka:29092"

create_topic () {
  docker compose exec kafka kafka-topics \
    --bootstrap-server "$BOOTSTRAP_SERVER" \
    --create \
    --if-not-exists \
    --topic "$1" \
    --partitions "$2" \
    --replication-factor 1
}

create_topic transactions.raw 6
create_topic transactions.valid 6
create_topic transactions.enriched 6
create_topic transactions.dlq 3

create_topic customers 3
create_topic merchants 3

create_topic customer.metrics.5m 6
create_topic customer.metrics.1h 6
create_topic customer.metrics.24h 6

create_topic merchant.metrics.5m 6

create_topic connect.dlq 3

create_topic transactions.deduped 6
create_topic transactions.late 3

echo "Kafka topics created."