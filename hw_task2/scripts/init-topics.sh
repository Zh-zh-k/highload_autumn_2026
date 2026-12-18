#!/bin/bash

set -euo pipefail

BOOTSTRAP="kafka-1:9092,kafka-2:9092,kafka-3:9092"
KAFKA_TOPICS="/opt/kafka/bin/kafka-topics.sh"

echo "Creating events topic..."

"$KAFKA_TOPICS" \
    --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists \
    --topic events \
    --partitions 3 \
    --replication-factor 3 \
    --config min.insync.replicas=2

echo "Creating dead letter topic..."

"$KAFKA_TOPICS" \
    --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists \
    --topic events.dlt \
    --partitions 3 \
    --replication-factor 3

echo "Topics initialized successfully."

"$KAFKA_TOPICS" \
    --bootstrap-server "$BOOTSTRAP" \
    --describe