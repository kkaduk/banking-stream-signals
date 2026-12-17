package io.bankstream.demo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.bankstream.contracts.FeatureVector;
import io.bankstream.contracts.GraphEdge;
import io.bankstream.contracts.Json;
import io.bankstream.contracts.Signal;
import io.bankstream.contracts.Topics;
import io.bankstream.contracts.TransactionEvent;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class DemoEvidenceTest {
    private final Scenario scenario = Scenario.inPane("demo-c0ffee21", Instant.ofEpochMilli(600_000));
    private final DemoEvidence evidence = new DemoEvidence(scenario, true);

    @Test
    void distinguishesOneHopTwoHopAndOtherRuns() {
        String subject = scenario.subjects().get("hub-a");
        send(Topics.SIGNALS, signal("one", "NEIGHBORHOOD_SKETCH", "ACCOUNT:some-other-run", "OUTGOING:PLN", Map.of()));
        send(Topics.SIGNALS, signal("two", "NEIGHBORHOOD_SKETCH", subject, "TWO_HOP_RELAY:PLN", Map.of()));
        assertTrue(passed("TWO_HOP_SKETCH"));
        assertFalse(passed("NEIGHBORHOOD_SKETCH"));
        send(Topics.SIGNALS, signal("one", "NEIGHBORHOOD_SKETCH", subject, "OUTGOING:PLN", Map.of()));
        assertTrue(passed("NEIGHBORHOOD_SKETCH"));
    }

    @Test
    void requiresAnOracleDistanceForAnn() {
        String subject = scenario.subjects().get("hub-a");
        Signal embedding = signal("embed", "GRAPH_EMBEDDING", subject, null, Map.of("embeddingDimensions", 32.0));
        send(Topics.SIGNALS, embedding);
        assertFalse(passed("GRAPH_EMBEDDING"));
        send(Topics.GRAPH_SIGNALS, embedding);
        assertTrue(passed("GRAPH_EMBEDDING"));
        assertFalse(passed("ORACLE_ANN"));
        send(Topics.GRAPH_SIGNALS, signal("ann", "GRAPH_EMBEDDING", subject, null,
                Map.of("nearestOtherSubjectCosineDistance", 0.21)));
        assertTrue(passed("ORACLE_ANN"));
    }

    @Test
    void verifiesObservedActiveEdgeTransitions() {
        GraphEdge transfer = edge("transfer", "TRANSFER", true);
        GraphEdge device = edge("device", "SHARED_DEVICE", true);
        send(Topics.EDGES, transfer);
        send(Topics.EDGES, edge("transfer", "TRANSFER", false));
        send(Topics.EDGES, edge("device", "SHARED_DEVICE", false));
        assertFalse(passed("EDGE_CDC"));
        send(Topics.EDGES, device);
        send(Topics.EDGES, edge("device", "SHARED_DEVICE", false));
        assertTrue(passed("EDGE_CDC"));
    }

    @Test
    void repeatRunsUseAPaneAfterThePreviousWatermark() {
        assertEquals(900_000, DemoRunner.nextPane(1_200_000, 0));
        assertEquals(1_500_000, DemoRunner.nextPane(1_200_000, 1_203_000));
    }

    @Test
    void countsCustomUploadsAndKeepsClockRecordsOutsideCanonicalTotals() {
        DemoEvidence upload = new DemoEvidence("demo-custom", false, false);
        TransactionEvent payment = transaction("original-payment", 2000, "sender");
        upload.registerInput(payment);
        upload.accept(Topics.TRANSACTIONS, Json.write(payment));
        upload.accept(Topics.TRANSACTIONS, Json.write(transaction("different-payment", 2100, "sender")));
        upload.accept(Topics.TRANSACTIONS, Json.write(transaction("clock-demo-custom~2", 2400, "clock")));
        upload.accept(Topics.TRANSACTIONS, Json.write(transaction("clock-demo-custom~2", 2400, "clock")));
        upload.accept(Topics.REJECTED, Json.write(Map.of("position", "transactions.raw.v1:2:42", "reason", "LATE")),
                "transactions.raw.v1:2:42"::equals);
        upload.accept(Topics.REJECTED, Json.write(Map.of("position", "transactions.raw.v1:2:99", "reason", "LATE")));

        assertEquals(2000L, upload.firstEventTime());
        assertEquals(2000L, upload.lastEventTime());
        assertEquals("ACCOUNT:sender", upload.graphSubject());
        assertEquals(2L, upload.observations());
        assertEquals(1, upload.observedClocks());
        DemoEvidence.Snapshot view = upload.snapshot("COMPLETE", "Finished", 1,
                new DemoEvidence.RunMetrics("JSONL", 1, 2000, 400, 1, Map.of(2, 1L), Map.of(), Map.of(), 0));
        assertEquals(1, view.canonical());
        assertEquals(Map.of(Topics.TRANSACTIONS, 1L, Topics.REJECTED, 1L), view.metrics().outputs());
        assertEquals(Map.of(2, 1L), view.metrics().partitions());
        assertEquals(1, view.metrics().observedClocks());
    }

    @Test
    void correlatesUploadSignalsByInputEvidenceAndPrefersACombinedVector() {
        DemoEvidence upload = new DemoEvidence("demo-input", false, false);
        upload.registerInput(transaction("original-payment", 2000, "sender"));
        Signal online = new Signal("online", "VELOCITY", "ACCOUNT:sender", null, 2000, 1, true,
                Map.of(), List.of("original-payment"), false);
        Signal graph = new Signal("graph", "GRAPH_TAINT", "ACCOUNT:sender", null, 2000, 1, true,
                Map.of(), List.of("original-payment"), false);
        upload.accept(Topics.SIGNALS, Json.write(online));
        upload.accept(Topics.GRAPH_SIGNALS, Json.write(graph));
        FeatureVector first = new FeatureVector("ACCOUNT:sender", 1, 2000, 3000, 3000,
                Map.of("VELOCITY", online), false);
        upload.accept(Topics.FEATURES, Json.write(first));
        assertEquals(first, upload.snapshot("OBSERVING", "", 1).vector());
        FeatureVector combined = new FeatureVector("ACCOUNT:sender", 2, 2000, 4000, 3000,
                Map.of("VELOCITY", online, "GRAPH_TAINT", graph), false);
        upload.accept(Topics.FEATURES, Json.write(combined));

        DemoEvidence.Snapshot view = upload.snapshot("COMPLETE", "", 1);
        assertEquals(Map.of("VELOCITY", 1L, "GRAPH_TAINT", 1L), view.metrics().algorithms());
        assertEquals(Map.of(Topics.SIGNALS, 1L, Topics.GRAPH_SIGNALS, 1L, Topics.FEATURES, 2L),
                view.metrics().outputs());
        assertEquals(combined, view.vector());
        assertEquals(graph, upload.publishedGraphSignal());
    }

    @Test
    void retainsOnlyASmallPreviewForLargeNamespacedRuns() {
        DemoEvidence volume = new DemoEvidence("demo-load", true, false);
        for (int index = 0; index < 100; index++) {
            TransactionEvent event = transaction("demo-load~tx-" + index, 2000 + index, "demo-load~sender");
            volume.registerInput(event);
            volume.accept(Topics.TRANSACTIONS, Json.write(event));
        }
        DemoEvidence.Snapshot view = volume.snapshot("COMPLETE", "", 100);
        assertEquals(100, view.canonical());
        assertEquals(40, view.transactions().size());
        assertEquals(2099L, view.asOf());
    }

    private boolean passed(String id) {
        return evidence.checks().stream().anyMatch(check -> check.id().equals(id) && check.observed());
    }

    private void send(String topic, Object record) {
        evidence.accept(topic, Json.write(record));
    }

    private Signal signal(String id, String algorithm, String subject, String scope, Map<String, Double> features) {
        return new Signal(id, algorithm, subject, null, scenario.asOf(), 1, true, features, List.of(), false, scope);
    }

    private GraphEdge edge(String id, String relationship, boolean active) {
        return new GraphEdge(id, scenario.runId() + "~reversal", active ? 1 : 2, scenario.asOf(),
                scenario.subjects().get("reversal-sender"), scenario.subjects().get("hub-a"), relationship, active);
    }

    private static TransactionEvent transaction(String id, long time, String sender) {
        return new TransactionEvent(id, 1, time, sender, "receiver", 1280, "PLN", "POSTED",
                null, null, null, null);
    }
}
