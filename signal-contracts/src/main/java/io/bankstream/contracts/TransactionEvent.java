package io.bankstream.contracts;

import java.util.Set;

/**
 * An immutable lifecycle revision. IDs must be stable, scoped tokens supplied by the source.
 * A correction carries the complete replacement revision. Amounts are in currency minor units.
 */
public record TransactionEvent(
        String transactionId,
        long revision,
        long eventTime,
        String senderId,
        String receiverId,
        long amountMinor,
        String currency,
        String status,
        String deviceId,
        String cardId,
        String ipId,
        String merchantId) {

    private static final Set<String> STATUSES =
            Set.of("AUTHORIZED", "POSTED", "DECLINED", "CANCELLED", "REVERSED");

    public TransactionEvent {
        WireValues.token(transactionId, "transactionId", 128);
        WireValues.revision(revision, eventTime);
        WireValues.token(senderId, "senderId", 128);
        WireValues.token(receiverId, "receiverId", 128);
        if (amountMinor < 0 || currency == null || !currency.matches("[A-Z]{3}")) {
            throw new IllegalArgumentException("Expected a non-negative minor-unit amount and currency code");
        }
        if (status == null || !STATUSES.contains(status)) {
            throw new IllegalArgumentException("Invalid transaction status");
        }
        WireValues.optionalToken(deviceId, "deviceId", 128);
        WireValues.optionalToken(cardId, "cardId", 128);
        WireValues.optionalToken(ipId, "ipId", 128);
        WireValues.optionalToken(merchantId, "merchantId", 128);
    }
}
