package io.bankstream.demo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.bankstream.contracts.GraphEdge;
import io.bankstream.contracts.Json;
import io.bankstream.contracts.Signal;
import io.bankstream.contracts.Topics;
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
}
