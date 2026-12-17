package io.bankstream.demo;

import static io.bankstream.demo.StreamInput.PartitionStrategy.EVEN;
import static io.bankstream.demo.StreamInput.PartitionStrategy.KEYED;
import static io.bankstream.demo.StreamInput.PartitionStrategy.PINNED;
import static io.bankstream.demo.StreamInput.PartitionStrategy.SKEWED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.bankstream.contracts.TransactionEvent;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class StreamRoutingTest {
    private static final List<Integer> PARTITIONS = List.of(0, 1, 2, 3, 4, 5);

    @Test
    void keyedAndSkewedUseStableLifecycleRouting() {
        assertEquals(StreamRouting.route(PARTITIONS, KEYED, null, "transaction-1", 1),
                StreamRouting.route(PARTITIONS, KEYED, null, "transaction-1", 100));
        assertEquals(StreamRouting.route(PARTITIONS, SKEWED, null, "transaction-1", 1),
                StreamRouting.route(PARTITIONS, SKEWED, null, "transaction-1", 100));
        int concentrated = 0;
        for (int index = 0; index < 10_000; index++) {
            if (StreamRouting.route(PARTITIONS, SKEWED, null, "transaction-" + index, index) == 0) {
                concentrated++;
            }
        }
        assertTrue(concentrated > 8200 && concentrated < 8800);
    }

    @Test
    void evenAndPinnedMakePartitionExperimentsPredictable() {
        List<Integer> outcome = new ArrayList<>();
        for (int index = 0; index < 12; index++) {
            outcome.add(StreamRouting.route(PARTITIONS, EVEN, null, "generated-" + index, index));
            assertEquals(4, StreamRouting.route(PARTITIONS, PINNED, 4, "generated-" + index, index));
        }
        assertEquals(List.of(0, 1, 2, 3, 4, 5, 0, 1, 2, 3, 4, 5), outcome);
    }

    @Test
    void rebasingKeepsRevisionsAndRelationshipsWithinAnIndependentRun() {
        String longToken = "x".repeat(128);
        var first = new TransactionEvent("tx", 1, 1000, longToken, "receiver", 10, "PLN", "POSTED",
                "phone/device", null, null, null);
        var second = new TransactionEvent("tx", 2, 1200, longToken, "receiver", 10, "PLN", "REVERSED",
                null, null, null, null);
        var replay = StreamRouting.rebase(first, "one", 3000);
        var next = StreamRouting.rebase(second, "one", 3000);
        assertEquals("one~tx", replay.transactionId());
        assertEquals(replay.transactionId(), next.transactionId());
        assertEquals(replay.senderId(), next.senderId());
        assertEquals(200, next.eventTime() - replay.eventTime());
        assertEquals(2, next.revision());
        assertTrue(replay.senderId().length() <= 128);
        assertTrue(replay.deviceId().startsWith("one~"));
        assertNotEquals(replay.senderId(), StreamRouting.rebase(first, "two", 3000).senderId());
    }
}
