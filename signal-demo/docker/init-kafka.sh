#!/usr/bin/env bash
set -euo pipefail

if (( $# > 1 )); then
    printf '%s\n' 'Usage: init-kafka.sh [create|expand-raw]' >&2
    exit 2
fi

action=${1:-create}
export KAFKA_PARTITIONS=${KAFKA_PARTITIONS:-6}
if [[ "$action" == create ]]; then
    exec bash "$(dirname -- "$0")/create-topics.sh"
elif [[ "$action" != expand-raw ]]; then
    printf '%s\n' 'Usage: init-kafka.sh [create|expand-raw]' >&2
    exit 2
fi

: "${KAFKA_BIN:?Set KAFKA_BIN to the Apache Kafka bin directory}"
: "${KAFKA_BOOTSTRAP_SERVERS:?Set KAFKA_BOOTSTRAP_SERVERS to the target brokers}"

target=$KAFKA_PARTITIONS
if ! [[ "$target" =~ ^[1-9][0-9]{0,8}$ ]]; then
    printf '%s\n' 'DEMO_KAFKA_PARTITIONS must be a positive integer.' >&2
    exit 2
fi

topic=transactions.raw.v1
topic_command=("$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS")
if [[ -n ${KAFKA_COMMAND_CONFIG:-} ]]; then
    topic_command+=(--command-config "$KAFKA_COMMAND_CONFIG")
fi

description=$("${topic_command[@]}" --describe --topic "$topic")
current=$(awk '{ for (i = 1; i < NF; i++) if ($i == "PartitionCount:") { print $(i + 1); exit } }' <<< "$description")
if ! [[ "$current" =~ ^[1-9][0-9]{0,8}$ ]]; then
    printf 'Cannot read the partition count for %s. Run kafka-init first.\n' "$topic" >&2
    exit 1
fi

if (( target < current )); then
    printf 'Kafka cannot reduce %s from %s to %s partitions.\n' "$topic" "$current" "$target" >&2
    exit 2
elif (( target == current )); then
    printf '%s already has %s partitions.\n' "$topic" "$current"
else
    "${topic_command[@]}" --alter --topic "$topic" --partitions "$target"
    printf 'Expanded %s from %s to %s partitions.\n' "$topic" "$current" "$target"
fi
