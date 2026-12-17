package io.bankstream.contracts;

import java.util.Map;

/** Latest available evidence by detector. Use the individual signal times to evaluate freshness. */
public record FeatureVector(
        String subjectId,
        long revision,
        long asOf,
        long emittedAt,
        long retentionMillis,
        Map<String, Signal> signals,
        boolean truncated) {

    public FeatureVector {
        WireValues.token(subjectId, "subjectId", 160);
        WireValues.revision(revision, asOf);
        if (emittedAt <= 0 || retentionMillis <= 0) {
            throw new IllegalArgumentException("Invalid feature vector timing");
        }
        signals = Map.copyOf(signals);
    }
}
