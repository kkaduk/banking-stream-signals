package io.bankstream.service;

import java.time.Duration;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("signals.graph")
record GraphSettings(boolean enabled, List<String> seedAlgorithms, Duration settleDelay, Duration lookback,
                     int batchSize, int outputBatchSize, int maxHops, int maxVertices, int maxNeighbors, int rounds,
                     boolean annEnabled, Duration lease) {
    GraphSettings {
        seedAlgorithms = seedAlgorithms == null ? List.of() : List.copyOf(seedAlgorithms);
        if (lease == null || lease.toMillis() < 1000) {
            throw new IllegalArgumentException("Graph lease must be at least one second");
        }
        if (enabled && (seedAlgorithms.stream().anyMatch(a -> a.startsWith("GRAPH_"))
                || seedAlgorithms.isEmpty() || seedAlgorithms.size() > batchSize)) {
            throw new IllegalArgumentException("The graph batch needs room for each configured seed algorithm");
        }
        if (settleDelay == null || settleDelay.isNegative() || lookback == null || lookback.isNegative() || lookback.isZero()
                || batchSize < 1 || batchSize > 100 || outputBatchSize < 1 || outputBatchSize > 1000
                || maxHops < 1 || maxHops > 5
                || maxVertices < 2 || maxVertices > 512 || maxNeighbors < 1 || maxNeighbors > 128
                || rounds < 1 || rounds > 50) {
            throw new IllegalArgumentException("Invalid graph worker limits");
        }
    }
}
