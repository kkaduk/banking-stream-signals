package io.bankstream.demo;

import io.bankstream.contracts.TransactionEvent;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Reproducible, time-scoped inputs for the Flink and Oracle demonstration. */
public record Scenario(String runId, List<TransactionEvent> transactions, Map<String, String> subjects,
                       long paneEnd, long asOf) {
    public static final long PANE_MS = Duration.ofMinutes(5).toMillis();
    public static final List<String> ONLINE_ALGORITHMS = List.of(
            "VELOCITY", "FAN_IN", "FAN_OUT", "SHARED_IDENTIFIER", "NEIGHBORHOOD_SKETCH",
            "TEMPORAL_CEP", "BOUNDED_ADJACENCY", "RAPID_RELAY", "CIRCULAR_TRANSFER_3",
            "TIME_BUCKETED_UNION_FIND");
    public static final List<String> GRAPH_ALGORITHMS = List.of(
            "GRAPH_TAINT", "GRAPH_TAINT_TARGET", "GRAPH_LANDMARK_DISTANCE", "GRAPH_LANDMARK_TARGET",
            "GRAPH_PERSONALIZED_PAGERANK", "GRAPH_PAGERANK_TARGET", "GRAPH_TEMPORAL_LABEL", "GRAPH_EMBEDDING");

    private static final long WATERMARK_MARGIN_MS = Duration.ofSeconds(3).toMillis();

    public Scenario {
        validateRunId(runId);
        transactions = List.copyOf(transactions);
        subjects = Collections.unmodifiableMap(new LinkedHashMap<>(subjects));
    }

    /** Uses the latest completed pane whose watermark record fits before the supplied time. */
    public static Scenario create(String runId, Instant now) {
        long cutoff = Objects.requireNonNull(now, "now").toEpochMilli() - WATERMARK_MARGIN_MS;
        long lastPaneEnd = Math.floorDiv(cutoff, PANE_MS) * PANE_MS;
        return inPane(runId, Instant.ofEpochMilli(lastPaneEnd - PANE_MS));
    }

    /** Uses exactly the supplied aligned event-time pane, including when time is simulated. */
    public static Scenario inPane(String runId, Instant paneStart) {
        validateRunId(runId);
        long start = Objects.requireNonNull(paneStart, "paneStart").toEpochMilli();
        if (start < 0 || start % PANE_MS != 0 || !paneStart.equals(Instant.ofEpochMilli(start))) {
            throw new IllegalArgumentException("The scenario must start at a five-minute UTC boundary");
        }
        String prefix = runId + "~";
        long end = start + PANE_MS;
        long clock = end + WATERMARK_MARGIN_MS;
        List<TransactionEvent> events = new ArrayList<>();

        events.add(event(prefix, start + 10_000, "declined", 1, "retry-account", "checkout",
                2500, "PLN", "DECLINED", null));
        events.add(event(prefix, start + 15_000, "retry", 1, "retry-account", "checkout",
                2500, "PLN", "POSTED", null));
        events.addAll(graphPayments(runId, start));

        events.add(posted(prefix, start, 170, "circle-a-b", "ring-a", "ring-b", 10_000, null));
        events.add(posted(prefix, start, 173, "circle-b-c", "ring-b", "ring-c", 9800, null));
        events.add(posted(prefix, start, 176, "circle-c-a", "ring-c", "ring-a", 9700, null));

        TransactionEvent payment = posted(prefix, start, 190, "reversal", "reversal-sender",
                "reversal-recipient", 6800, "reversal-device");
        events.add(payment);
        events.add(payment);
        events.add(event(prefix, start + 205_000, "reversal", 2, "reversal-sender", "reversal-recipient",
                6800, "PLN", "REVERSED", null));

        events.add(event(prefix, start + 220_000, "routine-pln", 1, "regular-a", "merchant-a",
                799, "PLN", "POSTED", null));
        events.add(event(prefix, start + 222_000, "routine-eur", 1, "regular-a", "merchant-b",
                490, "EUR", "POSTED", null));
        events.add(event(prefix, clock, "watermark", 1, "clock", "clock",
                0, "PLN", "AUTHORIZED", null));

        Map<String, String> subjects = new LinkedHashMap<>();
        for (String account : List.of("hub-a", "hub-b", "ring-a", "payer-a1", "retry-account", "recipient-a1",
                "reversal-sender")) {
            subjects.put(account, "ACCOUNT:" + prefix + account);
        }
        subjects.put("shared-device", "DEVICE:" + prefix + "shared-device");
        return new Scenario(runId, events, subjects, end, clock);
    }

    /** Tests whether an emitted, typed account or identifier belongs to this run. */
    public boolean matches(String subjectId) {
        if (subjectId == null) {
            return false;
        }
        int separator = subjectId.indexOf(':');
        return separator >= 0 && subjectId.startsWith(runId + "~", separator + 1);
    }

    /** Two comparable collection hubs with outgoing transfers for Oracle graph analysis. */
    static List<TransactionEvent> graphPayments(String runId, long start) {
        validateRunId(runId);
        List<TransactionEvent> events = new ArrayList<>();
        hub(runId + "~", start, events, "a", 20, "shared-device");
        hub(runId + "~", start, events, "b", 90, "shared-device-b");
        return List.copyOf(events);
    }

    private static void hub(String prefix, long start, List<TransactionEvent> events, String name,
                            int firstSecond, String sharedDevice) {
        String hub = "hub-" + name;
        for (int index = 1; index <= 3; index++) {
            events.add(posted(prefix, start, firstSecond + (index - 1) * 5, "collect-" + name + index,
                    "payer-" + name + index, hub, 12_500 + index * 100L, sharedDevice));
        }
        for (int index = 1; index <= 3; index++) {
            events.add(posted(prefix, start, firstSecond + 28 + (index - 1) * 5, "forward-" + name + index,
                    hub, "recipient-" + name + index, 12_000 - index * 100L, null));
        }
        events.add(posted(prefix, start, firstSecond + 42, "forward-again-" + name,
                "recipient-" + name + "1", "terminal-" + name, 11_500, null));
    }

    private static TransactionEvent posted(String prefix, long start, int seconds, String id, String sender,
                                           String receiver, long amount, String device) {
        return event(prefix, start + seconds * 1000L, id, 1, sender, receiver, amount, "PLN", "POSTED", device);
    }

    private static TransactionEvent event(String prefix, long timestamp, String id, long revision, String sender,
                                          String receiver, long amount, String currency, String status, String device) {
        return new TransactionEvent(prefix + id, revision, timestamp, prefix + sender, prefix + receiver,
                amount, currency, status, device == null ? null : prefix + device, null, null, null);
    }

    private static void validateRunId(String value) {
        if (value == null || !value.matches("[A-Za-z0-9][A-Za-z0-9-]{0,40}")) {
            throw new IllegalArgumentException("Use a run ID of up to 41 letters, digits or hyphens");
        }
    }
}
