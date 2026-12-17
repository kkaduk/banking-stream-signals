package io.bankstream.demo;

import io.bankstream.contracts.TransactionEvent;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import org.apache.kafka.common.utils.Utils;

final class StreamRouting {
    private StreamRouting() {}

    static int route(List<Integer> partitions, StreamInput.PartitionStrategy strategy,
                     Integer pinned, String transactionId, int ordinal) {
        int size = partitions.size();
        int hash = Utils.toPositive(Utils.murmur2(transactionId.getBytes(StandardCharsets.UTF_8)));
        return switch (strategy) {
            case KEYED -> partitions.get(hash % size);
            case EVEN -> partitions.get(ordinal % size);
            case SKEWED -> size == 1 || hash % 100 < 85
                    ? partitions.get(0) : partitions.get(1 + (hash / 100) % (size - 1));
            case PINNED -> pinned;
        };
    }

    static TransactionEvent rebase(TransactionEvent event, String runId, long delta) {
        return new TransactionEvent(token(runId, event.transactionId()), event.revision(),
                Math.addExact(event.eventTime(), delta), token(runId, event.senderId()), token(runId, event.receiverId()),
                event.amountMinor(), event.currency(), event.status(), token(runId, event.deviceId()),
                token(runId, event.cardId()), token(runId, event.ipId()), token(runId, event.merchantId()));
    }

    private static String token(String runId, String original) {
        if (original == null) {
            return null;
        }
        String prefix = runId + "~";
        String token = prefix + original;
        // Keep replay tokens path-safe when they may be used for bounded Oracle API lookups.
        if (token.length() <= 128 && !original.startsWith("hash~") && original.matches("[a-zA-Z0-9._~-]+")) {
            return token;
        }
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(original.getBytes(StandardCharsets.UTF_8));
            return prefix + "hash~" + HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException failure) {
            throw new IllegalStateException("SHA-256 is required by the Java runtime", failure);
        }
    }
}
