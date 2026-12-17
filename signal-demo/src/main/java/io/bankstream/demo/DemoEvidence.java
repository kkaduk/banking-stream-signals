package io.bankstream.demo;

import io.bankstream.contracts.FeatureVector;
import io.bankstream.contracts.GraphEdge;
import io.bankstream.contracts.Json;
import io.bankstream.contracts.Signal;
import io.bankstream.contracts.Topics;
import io.bankstream.contracts.TransactionEvent;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

final class DemoEvidence {
    private static final String TWO_HOP = "TWO_HOP_SKETCH";
    private static final String ANN = "ORACLE_ANN";
    private static final String ANN_DISTANCE = "nearestOtherSubjectCosineDistance";

    private final Scenario scenario;
    private final boolean annEnabled;
    private final Set<String> expectedCanonical;
    private final Set<String> canonical = new HashSet<>();
    private final Map<String, Signal> signals = new LinkedHashMap<>();
    private final Map<String, GraphEdge> changes = new LinkedHashMap<>();
    private final Set<String> activeEdges = new HashSet<>();
    private final Set<String> duplicateCanonical = new HashSet<>();
    private FeatureVector vector;
    private List<GraphEdge> oracleEdges = List.of();
    private Signal oracleSignal;

    DemoEvidence(Scenario scenario, boolean annEnabled) {
        this.scenario = scenario;
        this.annEnabled = annEnabled;
        expectedCanonical = new HashSet<>();
        for (TransactionEvent event : scenario.transactions()) {
            expectedCanonical.add(lifecycleIdentity(event));
        }
    }

    void accept(String topic, String payload) {
        switch (topic) {
            case Topics.TRANSACTIONS -> {
                TransactionEvent transaction = Json.read(payload, TransactionEvent.class);
                String key = lifecycleIdentity(transaction);
                if (expectedCanonical.contains(key) && !canonical.add(key)) {
                    duplicateCanonical.add(key);
                }
            }
            case Topics.EDGES -> {
                GraphEdge edge = Json.read(payload, GraphEdge.class);
                if (scenario.matches(edge.sourceId())) {
                    if (edge.active()) {
                        activeEdges.add(edge.edgeId());
                    } else if (activeEdges.contains(edge.edgeId())) {
                        changes.put(edge.edgeId(), edge);
                    }
                }
            }
            case Topics.SIGNALS, Topics.GRAPH_SIGNALS -> {
                Signal signal = Json.read(payload, Signal.class);
                boolean expectedTopic = topic.equals(Topics.SIGNALS)
                        ? isOnline(signal.algorithm()) : isGraph(signal.algorithm());
                if (expectedTopic && signal.active() && scenario.matches(signal.subjectId())) {
                    if ("NEIGHBORHOOD_SKETCH".equals(signal.algorithm()) && signal.scope() != null
                            && signal.scope().startsWith("TWO_HOP_RELAY:")) {
                        signals.putIfAbsent(TWO_HOP, signal);
                    } else {
                        signals.putIfAbsent(signal.algorithm(), signal);
                    }
                    if ("GRAPH_EMBEDDING".equals(signal.algorithm()) && signal.features().containsKey(ANN_DISTANCE)) {
                        signals.putIfAbsent(ANN, signal);
                    }
                }
            }
            case Topics.FEATURES -> {
                FeatureVector candidate = Json.read(payload, FeatureVector.class);
                if (vector == null && scenario.matches(candidate.subjectId())
                        && candidate.signals().values().stream().anyMatch(s -> isOnline(s.algorithm()))
                        && candidate.signals().values().stream().anyMatch(s -> isGraph(s.algorithm()))) {
                    vector = candidate;
                }
            }
            default -> throw new IllegalArgumentException("Unexpected demo observation topic");
        }
    }

    private static String lifecycleIdentity(TransactionEvent event) {
        return event.transactionId() + "/" + event.revision();
    }

    Signal publishedGraphSignal() {
        return signals.get("GRAPH_TAINT");
    }

    void storedNeighborhood(List<GraphEdge> edges) {
        oracleEdges = List.copyOf(edges);
    }

    void storedSignal(Signal signal) {
        oracleSignal = signal;
    }

    boolean needsOracleGraph() {
        return oracleEdges.isEmpty();
    }

    boolean needsOracleSignal() {
        return oracleSignal == null && publishedGraphSignal() != null;
    }

    List<Check> checks() {
        return expected(annEnabled).stream()
                .map(check -> new Check(check.id(), check.stage(), check.label(), observed(check.id())))
                .toList();
    }

    private boolean observed(String id) {
        return switch (id) {
            case "CANONICAL" -> duplicateCanonical.isEmpty() && canonical.size() == expectedCanonical.size();
            case "EDGE_CDC" -> changes.values().stream().anyMatch(edge -> edge.relationship().equals("TRANSFER"))
                    && changes.values().stream().anyMatch(edge -> edge.relationship().equals("SHARED_DEVICE"));
            case "ORACLE_GRAPH" -> !oracleEdges.isEmpty();
            case "ORACLE_SIGNAL" -> oracleSignal != null;
            case "FEATURE_VECTOR" -> vector != null;
            default -> signals.containsKey(id);
        };
    }

    static List<Check> expected(boolean annEnabled) {
        List<Check> checks = new ArrayList<>();
        checks.add(new Check("CANONICAL", "Pipeline", "Lifecycle and deduplication", false));
        for (String id : Scenario.ONLINE_ALGORITHMS) {
            checks.add(new Check(id, "Flink", label(id), false));
        }
        checks.add(new Check(TWO_HOP, "Flink", "Two-hop neighborhood sketch", false));
        checks.add(new Check("EDGE_CDC", "Pipeline", "Transfer and device edge deactivations", false));
        for (String id : Scenario.GRAPH_ALGORITHMS) {
            checks.add(new Check(id, "Oracle", label(id), false));
        }
        if (annEnabled) {
            checks.add(new Check(ANN, "Oracle", "Oracle nearest-neighbor distance", false));
        }
        checks.add(new Check("ORACLE_GRAPH", "Pipeline", "Oracle property graph query", false));
        checks.add(new Check("ORACLE_SIGNAL", "Pipeline", "Oracle signal lookup", false));
        checks.add(new Check("FEATURE_VECTOR", "Pipeline", "Combined online and graph vector", false));
        return List.copyOf(checks);
    }

    private static String label(String id) {
        return switch (id) {
            case "VELOCITY" -> "Transaction velocity";
            case "FAN_IN" -> "Fan-in";
            case "FAN_OUT" -> "Fan-out";
            case "SHARED_IDENTIFIER" -> "Shared identifier";
            case "NEIGHBORHOOD_SKETCH" -> "One-hop neighborhood sketch";
            case "BOUNDED_ADJACENCY" -> "Bounded adjacency";
            case "TIME_BUCKETED_UNION_FIND" -> "Time-bucketed Union-Find";
            case "TEMPORAL_CEP" -> "Decline followed by a posted transfer";
            case "RAPID_RELAY" -> "Rapid relay";
            case "CIRCULAR_TRANSFER_3" -> "Three-transfer cycle";
            case "GRAPH_TAINT" -> "Taint propagation";
            case "GRAPH_TAINT_TARGET" -> "Taint target";
            case "GRAPH_LANDMARK_DISTANCE" -> "Landmark distance";
            case "GRAPH_LANDMARK_TARGET" -> "Landmark target";
            case "GRAPH_PERSONALIZED_PAGERANK" -> "Personalized PageRank";
            case "GRAPH_PAGERANK_TARGET" -> "PageRank target";
            case "GRAPH_TEMPORAL_LABEL" -> "Temporal community label";
            case "GRAPH_EMBEDDING" -> "Structural embedding";
            default -> id;
        };
    }

    private static boolean isOnline(String algorithm) {
        return Scenario.ONLINE_ALGORITHMS.contains(algorithm);
    }

    private static boolean isGraph(String algorithm) {
        return Scenario.GRAPH_ALGORITHMS.contains(algorithm);
    }

    Snapshot snapshot(String state, String message, int published) {
        return new Snapshot(scenario.runId(), state, message, published, canonical.size(),
                scenario.asOf(), scenario.subjects(), scenario.transactions(), checks(),
                Collections.unmodifiableMap(new LinkedHashMap<>(signals)), List.copyOf(changes.values()),
                oracleEdges, oracleSignal, vector);
    }

    record Check(String id, String stage, String label, boolean observed) {}

    record Snapshot(String runId, String state, String message, int published, int canonical,
                    long asOf, Map<String, String> subjects, List<TransactionEvent> transactions,
                    List<Check> checks, Map<String, Signal> signals, List<GraphEdge> edgeChanges,
                    List<GraphEdge> oracleEdges, Signal oracleSignal, FeatureVector vector) {
        static Snapshot beforeRun(String id, String state, String message, boolean annEnabled) {
            return new Snapshot(id, state, message, 0, 0, 0, Map.of(), List.of(), expected(annEnabled),
                    Map.of(), List.of(), List.of(), null, null);
        }
    }
}
