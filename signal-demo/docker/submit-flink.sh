#!/usr/bin/env bash
set -euo pipefail

flink=/opt/flink/bin/flink
cluster=jobmanager:8081
job_jar=/opt/bankstream/signal-flink-job.jar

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
        --brokers kafka:9092 --checkpoints "$checkpoints" --parallelism 1 "$@"
}

submit_if_missing bankstream-transaction-signals io.bankstream.flink.SignalPipeline \
    file:///opt/flink/checkpoints/online --dsu-shards 1
submit_if_missing bankstream-feature-view io.bankstream.flink.view.FeatureViewJob \
    file:///opt/flink/checkpoints/features
