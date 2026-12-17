package io.bankstream.contracts;

import java.util.List;
import java.util.Map;

/**
 * A detector observation. Identity includes the detector and evidence scope.
 * A higher revision with active=false invalidates the previously published observation.
 */
public record Signal(
        String signalId,
        String algorithm,
        String subjectId,
        String transactionId,
        long eventTime,
        long revision,
        boolean active,
        Map<String, Double> features,
        List<String> evidence,
        boolean truncated,
        String scope) {

    public Signal(String signalId, String algorithm, String subjectId, String transactionId,
                  long eventTime, long revision, boolean active, Map<String, Double> features,
                  List<String> evidence, boolean truncated) {
        this(signalId, algorithm, subjectId, transactionId, eventTime, revision, active, features, evidence,
                truncated, null);
    }

    public Signal {
        WireValues.token(signalId, "signalId", 256);
        WireValues.token(algorithm, "algorithm", 100);
        WireValues.optionalToken(scope, "scope", 100);
        if (algorithm.contains("/") || (scope != null && scope.contains("/"))) {
            throw new IllegalArgumentException("Algorithm and scope cannot contain a slash");
        }
        WireValues.token(subjectId, "subjectId", 160);
        WireValues.optionalToken(transactionId, "transactionId", 128);
        WireValues.revision(revision, eventTime);
        features = Map.copyOf(features);
        evidence = List.copyOf(evidence);
        features.forEach((name, value) -> {
            WireValues.token(name, "feature name", 100);
            if (!Double.isFinite(value)) {
                throw new IllegalArgumentException("Features must contain finite values");
            }
        });
        evidence.forEach(id -> WireValues.token(id, "evidence ID", 256));
    }
}
