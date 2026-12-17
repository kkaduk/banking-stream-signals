#!/usr/bin/env bash
set -euo pipefail

flink=/opt/flink/bin/flink
cluster=jobmanager:8081
job_jar=/opt/bankstream/signal-flink-job.jar
parallelism=${DEMO_FLINK_PARALLELISM:-2}

if ! [[ "$parallelism" =~ ^[1-9][0-9]*$ ]]; then
    printf '%s\n' 'DEMO_FLINK_PARALLELISM must be a positive integer.' >&2
    exit 2
fi

submit_if_missing() {
    local name=$1
    local entrypoint=$2
    local checkpoints=$3
    shift 3
    local jobs
    jobs=$("$flink" list -r -m "$cluster")
    if printf '%s\n' "$jobs" | grep -Fq ": $name ("; then
        printf 'Flink job already active: %s\n' "$name"
        return
    fi
    "$flink" run -d -m "$cluster" -c "$entrypoint" "$job_jar" \
        --brokers kafka:9092 --checkpoints "$checkpoints" --parallelism "$parallelism" \
        --kafka.partition.discovery.interval.ms 10000 "$@"
}

submit_if_missing bankstream-transaction-signals io.bankstream.flink.SignalPipeline \
    file:///opt/flink/checkpoints/online --dsu-shards 1
submit_if_missing bankstream-feature-view io.bankstream.flink.view.FeatureViewJob \
    file:///opt/flink/checkpoints/features
