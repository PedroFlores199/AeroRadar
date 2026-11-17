#!/bin/sh
set -eu
for topic in flight-positions flight-alerts flight-enriched flight-windows; do
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic "$topic" --partitions 3 --replication-factor 1
done
