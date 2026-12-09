#!/usr/bin/env bash
set -euo pipefail

docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:19092 \
  --create --if-not-exists \
  --topic telemetry.events --partitions 3 --replication-factor 1 \
  --config retention.ms=86400000 --config retention.bytes=268435456

docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:19092 \
  --create --if-not-exists \
  --topic dead-letter.events --partitions 1 --replication-factor 1 \
  --config retention.ms=604800000 --config retention.bytes=67108864
