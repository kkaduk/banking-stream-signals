#!/usr/bin/env bash
set -euo pipefail

: "${KAFKA_BIN:?Set KAFKA_BIN to the Apache Kafka bin directory}"
: "${KAFKA_BOOTSTRAP_SERVERS:?Set KAFKA_BOOTSTRAP_SERVERS to the target brokers}"

partitions=${KAFKA_PARTITIONS:-24}
replicas=${KAFKA_REPLICATION_FACTOR:-3}
min_insync=${KAFKA_MIN_INSYNC_REPLICAS:-2}
retention_ms=${KAFKA_RETENTION_MS:-604800000}
if ! [[ "$partitions" =~ ^[1-9][0-9]*$ && "$replicas" =~ ^[1-9][0-9]*$ &&
        "$min_insync" =~ ^[1-9][0-9]*$ && "$retention_ms" =~ ^[1-9][0-9]*$ ]] ||
    (( min_insync > replicas )); then
    printf '%s\n' 'Invalid topic partition, replication, ISR, or retention settings.' >&2
    exit 2
fi

topic_command=("$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS")
if [[ -n ${KAFKA_COMMAND_CONFIG:-} ]]; then
    topic_command+=(--command-config "$KAFKA_COMMAND_CONFIG")
fi

create_topic() {
    local topic=$1
    local policy=$2
    "${topic_command[@]}" --create --if-not-exists --topic "$topic" \
        --partitions "$partitions" --replication-factor "$replicas" \
        --config "min.insync.replicas=$min_insync" \
        --config "cleanup.policy=$policy" --config "retention.ms=$retention_ms"
}

for topic in transactions.raw.v1 transactions.canonical.v1 transactions.rejected.v1 \
    transactions.decisions.v1 signals.repair.v1 graph.edges.v1 signals.online.v1 signals.graph.v1 projection.rejected.v1; do
    create_topic "$topic" delete
done
create_topic signals.features.v1 compact,delete
