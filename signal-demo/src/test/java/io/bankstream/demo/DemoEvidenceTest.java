package io.bankstream.demo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import io.bankstream.contracts.CoverageIssue;
import io.bankstream.contracts.FeatureVector;
import io.bankstream.contracts.GraphEdge;
import io.bankstream.contracts.InputDecision;
import io.bankstream.contracts.Json;
import io.bankstream.contracts.Signal;
import io.bankstream.contracts.Topics;
import io.bankstream.contracts.TransactionEvent;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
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
        upload.acknowledge(2, 42);
        upload.accept(Topics.REJECTED, Json.write(Map.of("position", "transactions.raw.v1:2:42", "reason", "LATE")));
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

    @Test
    void matchesExactAcknowledgementsAndReportsTheGuidedReversal() {
        int offset = 0;
        for (TransactionEvent tx : scenario.transactions()) {
            offset += 2;
            evidence.acknowledge(0, offset);
            boolean duplicate = offset > 2 && tx.equals(scenario.transactions().get(offset / 2 - 2));
            InputDecision decision = new InputDecision(Topics.RAW + ":0:" + offset, 2000,
                    duplicate ? "DUPLICATE" : "ACCEPTED", null, tx, !duplicate && tx.status().equals("POSTED"));
            send(Topics.DECISIONS, decision);
            send(Topics.DECISIONS, decision);
        }
        send(Topics.DECISIONS, new InputDecision(Topics.RAW + ":0:3", 2000, "INVALID", "invalid", null, false));
        assertTrue(passed("DECISIONS"));
        assertFalse(passed("REPAIRS"));
        String reversal = scenario.runId() + "~reversal";
        send(Topics.REPAIRS, new CoverageIssue("CORRECTION", reversal, Topics.RAW + ":0:43", 790000, 805000));
        assertFalse(passed("REPAIRS"));
        send(Topics.REPAIRS, new CoverageIssue("CORRECTION", reversal, Topics.RAW + ":0:44", 790000, 805000));
        assertTrue(passed("REPAIRS"));
        var result = evidence.snapshot("OBSERVING", "", 25);
        assertEquals(27, result.checks().size());
        assertEquals(Map.of("ACCEPTED", 24L, "DUPLICATE", 1L), result.coverage().outcomes());
        assertEquals(21, result.coverage().firstPosts());
        assertEquals(Map.of("CORRECTION", 1L), result.coverage().reasons());
        assertEquals(25, result.coverage().decisions().size());
        assertEquals(1, result.coverage().issues().size());
    }

    @Test
    void countsAllCoverageEventsWithBoundedSamplesAndIgnoresUnrelatedSubjects() {
        DemoEvidence volume = new DemoEvidence("demo-load", true, false);
        for (int i = 0; i < 100; i++) {
            volume.acknowledge(3, i);
            volume.accept(Topics.DECISIONS, Json.write(new InputDecision(Topics.RAW + ":3:" + i, 1000,
                    "INVALID", "invalid", null, false)));
            volume.accept(Topics.REPAIRS, Json.write(new CoverageIssue("DSU_OVERFLOW", "shard",
                    "demo-load~tx-" + i, 0, 1000)));
        }
        volume.accept(Topics.REPAIRS, Json.write(new CoverageIssue("FEATURE_SIZE_LIMIT", "ACCOUNT:demo-load~x",
                "signal", 0, 1000)));
        volume.accept(Topics.REPAIRS, Json.write(new CoverageIssue("FEATURE_SIZE_LIMIT", "ACCOUNT:other~x",
                "signal", 0, 1000)));
        var result = volume.snapshot("COMPLETE", "", 100);
        assertEquals(Map.of(Topics.DECISIONS, 100L, Topics.REPAIRS, 101L), result.metrics().outputs());
        assertEquals(Map.of("DSU_OVERFLOW", 100L, "FEATURE_SIZE_LIMIT", 1L), result.coverage().reasons());
        assertEquals(40, result.coverage().decisions().size());
        assertEquals(40, result.coverage().issues().size());
    }

    @Test
    void graphRunWaitsForOracleAndProbesTheFlinkHubInsteadOfTheFirstPayer() {
        var request = DemoRunner.Request.graph();
        var payments = Scenario.graphPayments(scenario.runId(), 600000);
        assertEquals(14, payments.size());
        assertEquals(payments.size(), request.planned());
        var graph = new DemoEvidence(scenario.runId(), true, false);
        payments.forEach(graph::registerInput);
        graph.storedNeighborhood(List.of(edge("payer-edge", "TRANSFER", true)));
        assertTrue(graph.customCaptureComplete(true));
        String hub = scenario.subjects().get("hub-a");
        Signal seed = signal("seed", "FAN_IN", hub, "INCOMING:PLN", Map.of());
        graph.accept(Topics.SIGNALS, Json.write(seed));
        assertEquals(hub, graph.graphSubject());
        assertTrue(graph.needsOracleGraph());
        assertTrue(graph.needsOracleSeed());
        assertFalse(graph.customCaptureComplete(true));
        graph.storedSeed(seed);
        graph.storedNeighborhood(List.of(edge("hub-edge", "TRANSFER", true)));
        for (String id : Scenario.GRAPH_ALGORITHMS) {
            graph.accept(Topics.GRAPH_SIGNALS, Json.write(signal("GRAPH:" + id, id, hub, null, Map.of())));
        }
        assertTrue(graph.customCaptureComplete(true));
        assertFalse(graph.graphExampleComplete());
        var metrics = new DemoEvidence.RunMetrics("GRAPH", 14, 0, 0, 1, Map.of(), Map.of(), Map.of(), 0);
        assertFalse(graph.onlyStoragePending(metrics));
        graph.accept(Topics.TRANSACTIONS, Json.write(transaction("clock-" + scenario.runId() + "~0", 903000, "clock")));
        assertTrue(graph.onlyStoragePending(metrics));
        graph.storedSignal(graph.publishedGraphSignal());
        assertFalse(graph.onlyStoragePending(metrics));
        assertTrue(graph.graphExampleComplete());
        assertEquals(seed, graph.snapshot("COMPLETE", "", 14).oracleSeed());
    }

    @Test
    void delayedReadbackRequiresThePublishedSignalAndStopsAfterConfirmation() throws Exception {
        String hub = scenario.subjects().get("hub-a");
        Signal expected = signal("GRAPH:TAINT:123", "GRAPH_TAINT", hub, null, Map.of());
        send(Topics.GRAPH_SIGNALS, expected);
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var calls = new AtomicInteger();
        server.createContext("/api/v1/signals/" + expected.signalId(), exchange -> {
            try (exchange) {
                int attempt = calls.incrementAndGet();
                if (attempt == 1) {
                    exchange.sendResponseHeaders(404, -1);
                    return;
                }
                Signal result = attempt == 2 ? signal("other", "GRAPH_TAINT", hub, null, Map.of()) : expected;
                byte[] body = Json.write(result).getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            }
        });
        server.start();
        try {
            var runner = new DemoRunner("unused", "http://127.0.0.1:" + server.getAddress().getPort(),
                    Duration.ofSeconds(1), true);
            runner.probeStoredSignal(evidence);
            assertFalse(passed("ORACLE_SIGNAL"));
            runner.probeStoredSignal(evidence);
            assertFalse(passed("ORACLE_SIGNAL"));
            runner.probeStoredSignal(evidence);
            assertTrue(passed("ORACLE_SIGNAL"));
            runner.probeStoredSignal(evidence);
            assertEquals(3, calls.get());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void separatesProjectionWritesFromRetriesAndOtherTopics() {
        var metrics = DemoSystem.serviceMetrics("""
                bank_signals_projection_records_total{application="signal-service",outcome="written",topic="graph.edges.v1"} 0.0
                bank_signals_projection_records_total{topic="graph.edges.v1",outcome="rejected"} 7
                bank_signals_projection_retries_total{application="signal-service",topic="graph.edges.v1"} 342
                bank_signals_projection_records_total{topic="signals.online.v1",outcome="written"} 20
                bank_signals_projection_retries_total{topic="signals.repair.v1"} 13
                bank_signals_projection_lag{topic="graph.edges.v1",worker="0"} 4932
                bank_signals_projection_lag{topic="graph.edges.v1",worker="1"} 200
                bank_signals_projection_lag{topic="signals.online.v1",worker="0"} -1
                bank_signals_projection_lag{topic="signals.graph.v1",worker="0"} 712
                bank_signals_graph_pending{algorithm="FAN_IN",application="signal-service"} 884
                bank_signals_graph_pending{algorithm="RAPID_RELAY",application="signal-service"} 24888
                """);
        assertEquals(Map.of("edges_written", 0L, "edges_retries", 342L, "online_written", 20L,
                "edges_lag", 4932L, "graph_lag", 712L, "fan_in_pending", 884L, "rapid_relay_pending", 24888L), metrics);
    }

    @Test
    void exposesOnlyKnownServiceMetricsAndPreservesUnknownValuesAsMissing() {
        var metrics = DemoSystem.serviceMetrics("""
                # HELP bank_signals_repair_open Open issues
                bank_signals_audit_scan_epoch{application="signal-service"} 1.8E9
                bank_signals_repair_open -1.0
                bank_signals_audit_offsets_remaining 0.0
                bank_signals_graph_barrier_waits_total{application="signal-service"} 3.0
                bank_signals_graph_seeds_staged_total NaN
                bank_signals_graph_outbox_published_total garbage
                bank_signals_projection_records_total 42
                """);
        assertEquals(Map.of("bank_signals_audit_scan_epoch", 1800000000L, "bank_signals_audit_offsets_remaining", 0L,
                "bank_signals_graph_barrier_waits_total", 3L), metrics);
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
