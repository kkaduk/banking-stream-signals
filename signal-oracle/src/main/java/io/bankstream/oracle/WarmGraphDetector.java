package io.bankstream.oracle;

import io.bankstream.contracts.Signal;

import java.util.List;
import java.util.Map;

/**
 * An extension evaluates one bounded, revision-consistent graph sample after the primary seed is stored.
 * Register a provider through ServiceLoader or supply it to OracleGraphAnalytics explicitly.
 */
public interface WarmGraphDetector {
    String algorithm();

    List<Finding> detect(Signal seed, GraphSample sample);

    record Finding(String subjectId, Map<String, Double> features, List<String> evidence) {
        public Finding {
            features = Map.copyOf(features);
            evidence = List.copyOf(evidence);
        }
    }
}
