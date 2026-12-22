#!/usr/bin/env bash
# Create topics with explicit settings instead of relying on broker auto-create.
set -euo pipefail
BOOTSTRAP=kafka:9092
TOPICS=/opt/kafka/bin/kafka-topics.sh

create() {
  "$TOPICS" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists "$@"
}

# Raw trades keyed by pair: one pair always lands on the same partition, so per-pair order holds.
create --topic indodax.trades.raw --partitions 3 --replication-factor 1 \
  --config retention.ms=604800000 --config compression.type=producer

# Anything the collector could not parse, kept for a month for debugging.
create --topic indodax.trades.dlq --partitions 1 --replication-factor 1 \
  --config retention.ms=2592000000

"$TOPICS" --bootstrap-server "$BOOTSTRAP" --list
