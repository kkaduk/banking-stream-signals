package io.bankstream.demo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.bankstream.contracts.Json;
import io.bankstream.contracts.TransactionEvent;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import org.junit.jupiter.api.Test;

class StreamInputTest {
    private static final Instant PANE = Instant.parse("2026-12-17T10:00:00Z");

    @Test
    void acceptsPrettyJsonAndRemovesTheTemporaryUpload() throws Exception {
        TransactionEvent event = transaction(1, 2000, "POSTED");
        String pretty = Json.write(event).replace(",\"", ",\n\"");
        Path spool;
        try (StreamInput.Upload upload = StreamInput.spool(bytes(pretty), false);
             StreamInput.Cursor cursor = upload.open()) {
            spool = upload.path();
            assertTrue(Files.exists(spool));
            assertFalse(upload.jsonLines());
            assertEquals(1, upload.count());
            assertEquals(event, cursor.next());
            assertNull(cursor.next());
        }
        assertFalse(Files.exists(spool));
    }

    @Test
    void streamsJsonLinesWithExactKeysRevisionAndEventTime() throws Exception {
        TransactionEvent original = transaction(1, 4000, "POSTED");
        TransactionEvent reversed = transaction(2, 2000, "REVERSED");
        String content = "\uFEFF" + Json.write(original) + "\r\n" + Json.write(reversed);
        try (StreamInput.Upload upload = StreamInput.spool(bytes(content), true);
             StreamInput.Cursor cursor = upload.open()) {
            assertTrue(upload.jsonLines());
            assertEquals(2, upload.count());
            assertEquals(2000, upload.minEventTime());
            assertEquals(4000, upload.maxEventTime());
            assertEquals(original, cursor.next());
            assertEquals(reversed, cursor.next());
            assertNull(cursor.next());
        }
    }

    @Test
    void rejectsMalformedInputWithTheLineNumberAndWithoutEchoingTheRecord() {
        String payload = Json.write(transaction(1, 2000, "POSTED")) + "\n{private}\n";
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> StreamInput.spool(bytes(payload), true));
        assertTrue(error.getMessage().contains("Line 2"));
        assertFalse(error.getMessage().contains("private"));
    }

    @Test
    void rejectsInvalidUtf8OversizedRecordsAndEmptyUploads() {
        assertThrows(IllegalArgumentException.class,
                () -> StreamInput.spool(new ByteArrayInputStream(new byte[] {(byte) 0xf0, (byte) 0xab}), true));
        IllegalArgumentException oversized = assertThrows(IllegalArgumentException.class,
                () -> StreamInput.spool(bytes("x".repeat(StreamInput.MAX_RECORD_BYTES + 1)), true));
        assertTrue(oversized.getMessage().startsWith("Line 1 exceeds"));
        assertThrows(IllegalArgumentException.class, () -> StreamInput.spool(bytes(""), true));
    }

    @Test
    void generatesReproducibleNamespacedEventsAndDifferentSkewProfiles() {
        List<TransactionEvent> uniform = sample(StreamInput.Distribution.UNIFORM);
        List<TransactionEvent> hotspot = sample(StreamInput.Distribution.HOTSPOT);
        List<TransactionEvent> zipf = sample(StreamInput.Distribution.ZIPF);
        assertEquals(uniform, sample(StreamInput.Distribution.UNIFORM));
        assertTrue(hotspot.stream().filter(event -> event.receiverId().endsWith("account-0")).count() > 700);
        assertTrue(zipf.stream().filter(event -> event.receiverId().endsWith("account-0")).count() > 150);
        assertTrue(uniform.stream().filter(event -> event.receiverId().endsWith("account-0")).count() < 50);
        assertTrue(uniform.stream().allMatch(event -> event.transactionId().startsWith("demo-one~")));
        for (TransactionEvent event : uniform) {
            assertNotEquals(event.senderId(), event.receiverId());
        }
    }

    @Test
    void concentratesBurstsEarlyWithoutMovingEventTimeBackwards() {
        List<TransactionEvent> burst = sample(StreamInput.Distribution.BURST);
        long start = PANE.toEpochMilli();
        assertEquals(800, burst.stream().filter(event -> event.eventTime() < start + 10_000).count());
        assertEquals(burst.stream().map(TransactionEvent::eventTime).sorted().toList(),
                burst.stream().map(TransactionEvent::eventTime).toList());
        assertTrue(burst.get(999).eventTime() < start + Scenario.PANE_MS);
    }

    @Test
    void supportsAHighLoadIteratorAndRejectsUnsupportedOptions() {
        StreamInput.Generator highLoad = new StreamInput.Generator(1_000_000, 100_000, 1,
                StreamInput.Distribution.UNIFORM, 100_000, StreamInput.PartitionStrategy.EVEN, null);
        Iterator<TransactionEvent> stream = StreamInput.generate("demo-one", PANE, highLoad);
        assertEquals("demo-one~tx-0", stream.next().transactionId());
        assertEquals("demo-one~tx-1", stream.next().transactionId());
        assertThrows(IllegalArgumentException.class, () -> new StreamInput.Generator(1_000_001, 2, 1,
                StreamInput.Distribution.UNIFORM, 0, StreamInput.PartitionStrategy.KEYED, null));
        assertThrows(IllegalArgumentException.class, () -> new StreamInput.Generator(1, 2, 1,
                StreamInput.Distribution.UNIFORM, 0, StreamInput.PartitionStrategy.PINNED, -1));
    }

    private static List<TransactionEvent> sample(StreamInput.Distribution distribution) {
        StreamInput.Generator config = new StreamInput.Generator(1000, 100, 19, distribution,
                0, StreamInput.PartitionStrategy.KEYED, null);
        List<TransactionEvent> sample = new ArrayList<>();
        StreamInput.generate("demo-one", PANE, config).forEachRemaining(sample::add);
        return sample;
    }

    private static TransactionEvent transaction(long revision, long time, String status) {
        return new TransactionEvent("external-id", revision, time, "sender", "recipient", 1042, "PLN",
                status, null, null, null, "merchant");
    }

    private static ByteArrayInputStream bytes(String value) {
        return new ByteArrayInputStream(value.getBytes(StandardCharsets.UTF_8));
    }
}
