package io.bankstream.contracts;

/** Affected business-time interval. Repair must also read surrounding detector history. */
public record CoverageIssue(String reason, String affectedKey, String reference, long fromMs, long throughMs) {
    public CoverageIssue {
        WireValues.token(reason, "reason", 40);
        WireValues.token(affectedKey, "affectedKey", 256);
        WireValues.token(reference, "reference", 256);
        if (fromMs < 0 || throughMs < fromMs) {
            throw new IllegalArgumentException("Invalid repair interval");
        }
    }
}
