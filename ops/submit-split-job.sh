#!/usr/bin/env bash
# Submit one job per invocation to an existing HA Flink cluster.
set -euo pipefail
: "${KAFKA_BOOTSTRAP_SERVERS:?Set the Kafka bootstrap addresses}"
: "${FLINK_CHECKPOINT_ROOT:?Set a shared checkpoint URI}"
: "${FLINK_DEPLOYMENT:?Set a stable, environment-specific deployment name}"
: "${FLINK_PARALLELISM:?Set the parallelism of this job}"
case "$FLINK_CHECKPOINT_ROOT" in
    file:*|/tmp/*) echo 'Use a durable shared checkpoint URI' >&2; exit 2 ;;
    *://*) ;;
    *) echo 'Expected a filesystem URI' >&2; exit 2 ;;
esac
job=${1:-}
class=io.bankstream.flink.SignalPipeline
args=()
case "$job" in
    intake) args=(--mode intake) ;;
    motifs) args=(--mode detectors --detectors transfer-motifs) ;;
    counters) args=(--mode detectors --detectors star-counters) ;;
    connectivity) args=(--mode detectors --detectors bucketed-union-find) ;;
    sequences) args=(--mode detectors --detectors temporal-cep,adjacency) ;;
    features) class=io.bankstream.flink.view.FeatureViewJob ;;
    *) echo 'Expected intake, motifs, counters, connectivity, sequences or features' >&2; exit 2 ;;
esac
restore=()
if [[ -n ${FLINK_RESTORE_URI:-} ]]; then
    restore=(-s "$FLINK_RESTORE_URI")
fi
jar=${FLINK_JOB_JAR:-signal-flink/target/signal-flink-1.0.0-SNAPSHOT-job.jar}
exec "${FLINK_CLI:-flink}" run -d "${restore[@]}" -c "$class" "$jar" \
    --brokers "$KAFKA_BOOTSTRAP_SERVERS" --parallelism "$FLINK_PARALLELISM" \
    --group "$FLINK_DEPLOYMENT" --transaction-prefix "$FLINK_DEPLOYMENT" \
    --checkpoints "${FLINK_CHECKPOINT_ROOT%/}/$FLINK_DEPLOYMENT/$job" \
    --strict-offsets "${FLINK_STRICT_OFFSETS:-true}" "${args[@]}"
