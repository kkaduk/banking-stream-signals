package io.bankstream.flink;

import java.time.Duration;
import java.util.Arrays;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.flink.api.java.utils.ParameterTool;

public record FlinkOptions(
        String brokers, String consumerGroup, String transactionPrefix, String checkpointDirectory,
        Duration checkpointInterval, Duration checkpointTimeout, Duration transactionTimeout,
        Duration outOfOrderness, Duration idleTimeout, Duration dedupRetention, int parallelism,
        int fanThreshold, int adjacencyLimit, int motifLimit, int dsuVertexLimit, int dsuShards,
        Set<String> enabledDetectors, Properties kafkaProperties, String mode, boolean strictOffsets) {

    public static FlinkOptions parse(String[] args) {
        ParameterTool config = ParameterTool.fromArgs(args);
        Duration checkpointInterval = duration(config, "checkpoint-interval-ms", "FLINK_CHECKPOINT_INTERVAL_MS", 1000);
        Duration checkpointTimeout = duration(config, "checkpoint-timeout-ms", "FLINK_CHECKPOINT_TIMEOUT_MS", 60_000);
        Duration transactionTimeout = duration(config, "transaction-timeout-ms", "KAFKA_TRANSACTION_TIMEOUT_MS", 300_000);
        if (transactionTimeout.compareTo(checkpointInterval.plus(checkpointTimeout)) <= 0) {
            throw new IllegalArgumentException("Kafka transaction timeout must exceed the checkpoint interval plus timeout");
        }
        Properties kafka = new Properties();
        config.toMap().forEach((key, value) -> {
            if (key.startsWith("kafka.")) {
                kafka.put(key.substring("kafka.".length()), value);
            }
        });
        String enabled = value(config, "detectors", "FLINK_DETECTORS", "");
        Set<String> detectors = Arrays.stream(enabled.split(",")).map(String::trim)
                .filter(name -> !name.isEmpty()).collect(Collectors.toUnmodifiableSet());
        String mode = value(config, "mode", "FLINK_JOB_MODE", "combined");
        if (!Set.of("combined", "intake", "detectors").contains(mode)
                || ("detectors".equals(mode) && detectors.isEmpty())
                || ("intake".equals(mode) && !detectors.isEmpty())) {
            throw new IllegalArgumentException("Use combined, intake, or detectors with an explicit detector list");
        }
        return new FlinkOptions(
                value(config, "brokers", "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
                value(config, "group", "FLINK_KAFKA_GROUP", "bankstream-flink"),
                value(config, "transaction-prefix", "FLINK_TRANSACTION_PREFIX", "bankstream-flink"),
                value(config, "checkpoints", "FLINK_CHECKPOINT_DIR", "file:///tmp/bankstream-checkpoints"),
                checkpointInterval, checkpointTimeout, transactionTimeout,
                duration(config, "out-of-orderness-ms", "FLINK_OUT_OF_ORDERNESS_MS", 2000),
                duration(config, "idle-timeout-ms", "FLINK_IDLE_TIMEOUT_MS", 15_000),
                flag(config, "keep-revisions", "FLINK_KEEP_REVISIONS") ? Duration.ZERO
                        : duration(config, "dedup-retention-ms", "FLINK_DEDUP_RETENTION_MS", 172_800_000),
                positive(config, "parallelism", "FLINK_PARALLELISM", 1),
                positive(config, "fan-threshold", "FLINK_FAN_THRESHOLD", 3),
                positive(config, "adjacency-limit", "FLINK_ADJACENCY_LIMIT", 128),
                positive(config, "motif-limit", "FLINK_MOTIF_LIMIT", 64),
                positive(config, "dsu-vertex-limit", "FLINK_DSU_VERTEX_LIMIT", 4096),
                positive(config, "dsu-shards", "FLINK_DSU_SHARDS", 16),
                detectors, kafka, mode,
                flag(config, "strict-offsets", "FLINK_STRICT_OFFSETS"));
    }

    private static boolean flag(ParameterTool config, String flag, String env) {
        return switch (value(config, flag, env, "false")) {
            case "true" -> true;
            case "false" -> false;
            default -> throw new IllegalArgumentException(flag + " must be true or false");
        };
    }

    private static Duration duration(ParameterTool config, String flag, String env, int fallback) {
        return Duration.ofMillis(positive(config, flag, env, fallback));
    }

    private static int positive(ParameterTool config, String flag, String env, int fallback) {
        int result = Integer.parseInt(value(config, flag, env, Integer.toString(fallback)));
        if (result <= 0) {
            throw new IllegalArgumentException(flag + " must be positive");
        }
        return result;
    }

    private static String value(ParameterTool config, String flag, String env, String fallback) {
        return config.get(flag, System.getenv().getOrDefault(env, fallback));
    }
}
