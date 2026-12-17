package io.bankstream.service;

import java.time.Duration;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("signals.graph")
record GraphSettings(boolean enabled, List<String> seedAlgorithms, Duration settleDelay, Duration lookback,
                     int batchSize, int outputBatchSize, int maxHops, int maxVertices, int maxNeighbors, int rounds,
                     boolean annEnabled) {
    GraphSettings {
        seedAlgorithms = seedAlgorithms == null ? List.of() : List.copyOf(seedAlgorithms);
        if (enabled && (seedAlgorithms.isEmpty() || seedAlgorithms.size() > batchSize)) {
            throw new IllegalArgumentException("The graph batch needs room for each configured seed algorithm");
        }
        if (settleDelay == null || settleDelay.isNegative() || lookback == null || lookback.isNegative() || lookback.isZero()
                || batchSize < 1 || batchSize > 100 || outputBatchSize < 1 || outputBatchSize > 1000
                || maxHops < 1 || maxHops > 5
                || maxVertices < 2 || maxVertices > 2_000 || maxNeighbors < 1 || maxNeighbors > 200
                || rounds < 1 || rounds > 50) {
            throw new IllegalArgumentException("Invalid graph worker limits");
        }
    }
}
