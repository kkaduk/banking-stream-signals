package io.bankstream.contracts;

import java.util.Set;

/** One disposition per physical source record, including non-postings and retries. */
public record InputDecision(String position, long observedAt, String outcome, String reason,
                            TransactionEvent transaction, boolean firstPosted) {
    private static final Set<String> OUTCOMES = Set.of("ACCEPTED", "LATE", "DUPLICATE", "STALE", "INVALID", "CONFLICT");

    public InputDecision {
        WireValues.token(position, "position", 256);
        if (!OUTCOMES.contains(outcome) || ("INVALID".equals(outcome) != (transaction == null))
                || (firstPosted && (!"ACCEPTED".equals(outcome) || !"POSTED".equals(transaction.status())))) {
            throw new IllegalArgumentException("Invalid input decision");
        }
    }
}
