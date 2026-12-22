package io.bankstream.demo;

import io.bankstream.contracts.CoverageIssue;
import io.bankstream.contracts.FeatureVector;
import io.bankstream.contracts.GraphEdge;
import io.bankstream.contracts.InputDecision;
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
    private static final int SAMPLE_LIMIT = 40;
    private static final String GUIDED_MODE = "GUIDED";

    private final String runId;
    private final String namespacePrefix;
    private final String clockPrefix;
    private final boolean namespaced;
    private final Scenario scenario;
    private final boolean annEnabled;
    private final Set<String> expectedCanonical = new HashSet<>();
    private final Set<String> canonical = new HashSet<>();
    private final Set<String> inputIds = new HashSet<>();
    private final List<TransactionEvent> transactions = new ArrayList<>();
    private final Map<String, Long> outputs = new LinkedHashMap<>();
    private final Map<String, Long> algorithms = new LinkedHashMap<>();
    private final Map<String, Signal> signals = new LinkedHashMap<>();
    private final Map<String, GraphEdge> changes = new LinkedHashMap<>();
    private final Set<String> activeEdges = new HashSet<>();
    private final Set<String> clockIds = new HashSet<>();
    private final List<RejectedRecord> rejections = new ArrayList<>();
    private final RawPositions positions = new RawPositions();
    private final Map<String, Long> outcomes = new LinkedHashMap<>();
    private final Map<String, Long> reasons = new LinkedHashMap<>();
    private final List<InputDecision> decisions = new ArrayList<>();
    private final List<CoverageIssue> issues = new ArrayList<>();
    private int firstPosts;
    private boolean reversalReported;
    private boolean duplicateCanonical;
    private int canonicalCount;
    private long firstEventTime;
    private long lastEventTime;
    private String graphSubject;
    private Signal graphSeed;
    private Signal oracleSeed;
    private Signal firstGraphSignal;
    private FeatureVector vector;
    private boolean combinedVector;
    private List<GraphEdge> oracleEdges = List.of();
    private Signal oracleSignal;

    DemoEvidence(Scenario scenario, boolean annEnabled) {
        this(scenario.runId(), true, annEnabled, scenario);
        graphSubject = scenario.subjects().get("hub-a");
        for (TransactionEvent event : scenario.transactions()) {
            expectedCanonical.add(lifecycleIdentity(event));
            captureInput(event);
        }
    }

    DemoEvidence(String runId, boolean namespaced, boolean annEnabled) {
        this(runId, namespaced, annEnabled, null);
    }

    private DemoEvidence(String runId, boolean namespaced, boolean annEnabled, Scenario scenario) {
        this.runId = runId;
        this.namespacePrefix = runId + "~";
        this.clockPrefix = "clock-" + namespacePrefix;
        this.namespaced = namespaced;
        this.scenario = scenario;
        this.annEnabled = annEnabled;
    }

    void registerInput(TransactionEvent event) {
        if (scenario == null) {
            captureInput(event);
        }
    }

    private void captureInput(TransactionEvent event) {
        if (transactions.size() < SAMPLE_LIMIT) {
            transactions.add(event);
        }
        if (!namespaced) {
            inputIds.add(event.transactionId());
        }
        firstEventTime = firstEventTime == 0 ? event.eventTime() : Math.min(firstEventTime, event.eventTime());
        lastEventTime = Math.max(lastEventTime, event.eventTime());
        if (graphSubject == null && event.status().equals("POSTED")) {
            graphSubject = "ACCOUNT:" + event.senderId();
        }
    }

    void acknowledge(int partition, long offset) {
        positions.acknowledge(partition, offset);
    }

    void accept(String topic, String payload) {
        switch (topic) {
            case Topics.DECISIONS -> acceptDecision(Json.read(payload, InputDecision.class));
            case Topics.REPAIRS -> acceptIssue(Json.read(payload, CoverageIssue.class));
            case Topics.TRANSACTIONS -> acceptTransaction(Json.read(payload, TransactionEvent.class));
            case Topics.EDGES -> acceptEdge(Json.read(payload, GraphEdge.class));
            case Topics.SIGNALS, Topics.GRAPH_SIGNALS -> acceptSignal(topic, Json.read(payload, Signal.class));
            case Topics.FEATURES -> acceptVector(Json.read(payload, FeatureVector.class));
            case Topics.REJECTED -> {
                RejectedRecord rejected = Json.read(payload, RejectedRecord.class);
                if (positions.owns(rejected.position())) {
                    countOutput(topic);
                    if (rejections.size() < SAMPLE_LIMIT) {
                        rejections.add(rejected);
                    }
                }
            }
            default -> throw new IllegalArgumentException("Unexpected demo observation topic");
        }
    }

    private void acceptDecision(InputDecision decision) {
        if (!positions.firstDecision(decision.position())) {
            return;
        }
        countOutput(Topics.DECISIONS);
        outcomes.merge(decision.outcome(), 1L, Long::sum);
        if (decision.firstPosted()) {
            firstPosts++;
        }
        if (decisions.size() < SAMPLE_LIMIT) {
            decisions.add(decision);
        }
    }

    private void acceptIssue(CoverageIssue issue) {
        // Lifecycle issues reference a physical input. Detectors reference a transaction or typed subject.
        boolean matches = switch (issue.reason()) {
            case "CORRECTION", "LATE", "MISSING_PREDECESSOR", "CONFLICT" -> positions.owns(issue.reference());
            default -> belongsToTransaction(issue.reference()) || belongsToSubject(issue.affectedKey());
        };
        if (!matches) {
            return;
        }
        countOutput(Topics.REPAIRS);
        reasons.merge(issue.reason(), 1L, Long::sum);
        reversalReported |= "CORRECTION".equals(issue.reason())
                && (namespacePrefix + "reversal").equals(issue.affectedKey());
        if (issues.size() < SAMPLE_LIMIT) {
            issues.add(issue);
        }
    }

    private void acceptTransaction(TransactionEvent transaction) {
        if (transaction.transactionId().startsWith(clockPrefix)) {
            clockIds.add(transaction.transactionId());
            return;
        }
        if (!belongsToTransaction(transaction.transactionId())) {
            return;
        }
        if (scenario != null) {
            String key = lifecycleIdentity(transaction);
            if (!expectedCanonical.contains(key)) {
                return;
            }
            if (!canonical.add(key)) {
                duplicateCanonical = true;
                countOutput(Topics.TRANSACTIONS);
                return;
            }
        }
        canonicalCount++;
        countOutput(Topics.TRANSACTIONS);
    }

    private void acceptEdge(GraphEdge edge) {
        if (!belongsToTransaction(edge.transactionId())) {
            return;
        }
        countOutput(Topics.EDGES);
        if (scenario == null) {
            // Keep a small sample of revisions, including both active and deactivated edges.
            if (changes.size() < SAMPLE_LIMIT) {
                changes.putIfAbsent(edge.edgeId() + "/" + edge.revision(), edge);
            }
        } else if (edge.active()) {
            activeEdges.add(edge.edgeId());
        } else if (activeEdges.contains(edge.edgeId())) {
            changes.put(edge.edgeId(), edge);
        }
    }

    private void acceptSignal(String topic, Signal signal) {
        if (!belongsToSignal(signal)) {
            return;
        }
        countOutput(topic);
        String algorithm = signal.algorithm();
        algorithms.merge(algorithm, 1L, Long::sum);
        boolean expectedTopic = topic.equals(Topics.SIGNALS) ? isOnline(algorithm) : isGraph(algorithm);
        if (!expectedTopic || !signal.active()) {
            return;
        }
        if (graphSeed == null && ("FAN_IN".equals(algorithm) || "RAPID_RELAY".equals(algorithm))) {
            graphSeed = signal;
            if (!signal.subjectId().equals(graphSubject)) {
                // Keep the API sample and the first observed seed on the same hub.
                graphSubject = signal.subjectId();
                oracleEdges = List.of();
            }
        }
        if (firstGraphSignal == null && topic.equals(Topics.GRAPH_SIGNALS)) {
            firstGraphSignal = signal;
        }
        if ("NEIGHBORHOOD_SKETCH".equals(algorithm) && signal.scope() != null
                && signal.scope().startsWith("TWO_HOP_RELAY:")) {
            signals.putIfAbsent(TWO_HOP, signal);
        } else {
            signals.putIfAbsent(algorithm, signal);
        }
        if ("GRAPH_EMBEDDING".equals(algorithm) && signal.features().containsKey(ANN_DISTANCE)) {
            signals.putIfAbsent(ANN, signal);
        }
    }

    private void acceptVector(FeatureVector candidate) {
        if (!belongsToSubject(candidate.subjectId())
                && candidate.signals().values().stream().noneMatch(this::belongsToSignal)) {
            return;
        }
        countOutput(Topics.FEATURES);
        if (combinedVector) {
            return;
        }
        boolean combined = candidate.signals().values().stream().anyMatch(s -> isOnline(s.algorithm()))
                && candidate.signals().values().stream().anyMatch(s -> isGraph(s.algorithm()));
        if (combined || (scenario == null && vector == null)) {
            vector = candidate;
            combinedVector = combined;
        }
    }

    private boolean belongsToTransaction(String id) {
        return id != null && (namespaced ? id.startsWith(namespacePrefix) : inputIds.contains(id));
    }

    private boolean belongsToSignal(Signal signal) {
        return belongsToSubject(signal.subjectId()) || belongsToTransaction(signal.transactionId())
                || signal.evidence().stream().anyMatch(this::belongsToTransaction);
    }

    private boolean belongsToSubject(String subject) {
        if (!namespaced || subject == null) {
            return false;
        }
        int separator = subject.indexOf(':');
        return separator >= 0 && subject.startsWith(namespacePrefix, separator + 1);
    }

    private void countOutput(String topic) {
        outputs.merge(topic, 1L, Long::sum);
    }

    private static String lifecycleIdentity(TransactionEvent event) {
        return event.transactionId() + "/" + event.revision();
    }

    Signal graphSeed() {
        return graphSeed;
    }

    boolean needsOracleSeed() {
        return graphSeed != null && oracleSeed == null;
    }

    void storedSeed(Signal seed) {
        oracleSeed = seed;
    }

    boolean graphExampleComplete() {
        return oracleSignal != null && graphExampleCaptured();
    }

    private boolean graphExampleCaptured() {
        return graphSeed != null && oracleSeed != null && !oracleEdges.isEmpty()
                && Scenario.GRAPH_ALGORITHMS.stream().allMatch(signals::containsKey)
                && (!annEnabled || signals.containsKey(ANN));
    }

    boolean onlyStoragePending(RunMetrics metrics) {
        if (!needsOracleSignal() || metrics.expectedClocks() == 0 || observedClocks() < metrics.expectedClocks()) {
            return false;
        }
        return switch (metrics.mode()) {
            case GUIDED_MODE -> checks().stream().allMatch(check -> check.observed() || check.id().equals("ORACLE_SIGNAL"));
            case "GRAPH" -> graphExampleCaptured();
            default -> false;
        };
    }

    boolean customCaptureComplete(boolean quiet) {
        // A slow asynchronous graph worker can be silent for longer than the ordinary quiet period.
        return quiet && (graphSeed == null || firstGraphSignal != null);
    }

    Signal publishedGraphSignal() {
        return scenario == null ? firstGraphSignal : signals.get("GRAPH_TAINT");
    }

    void storedNeighborhood(List<GraphEdge> edges) {
        oracleEdges = List.copyOf(edges);
    }

    void storedSignal(Signal signal) {
        oracleSignal = signal;
    }

    boolean needsOracleGraph() {
        return graphSubject != null && oracleEdges.isEmpty();
    }

    boolean needsOracleSignal() {
        return oracleSignal == null && publishedGraphSignal() != null;
    }

    List<Check> checks() {
        return expected(annEnabled, scenario == null).stream()
                .map(check -> new Check(check.id(), check.stage(), check.label(), observed(check.id())))
                .toList();
    }

    private boolean observed(String id) {
        return switch (id) {
            case "DECISIONS" -> scenario == null ? !outcomes.isEmpty()
                    : outcomes.equals(Map.of("ACCEPTED", (long) expectedCanonical.size(), "DUPLICATE", 1L));
            case "REPAIRS" -> scenario == null ? !issues.isEmpty() : reversalReported;
            case "CANONICAL" -> scenario == null ? canonicalCount > 0
                    : !duplicateCanonical && canonical.size() == expectedCanonical.size();
            case "EDGE_CDC" -> scenario == null ? !changes.isEmpty()
                    : changes.values().stream().anyMatch(edge -> edge.relationship().equals("TRANSFER"))
                            && changes.values().stream().anyMatch(edge -> edge.relationship().equals("SHARED_DEVICE"));
            case "ORACLE_GRAPH" -> !oracleEdges.isEmpty();
            case "ORACLE_SIGNAL" -> oracleSignal != null;
            case "FEATURE_VECTOR" -> vector != null;
            default -> signals.containsKey(id);
        };
    }

    static List<Check> expected(boolean annEnabled) {
        return expected(annEnabled, false);
    }

    private static List<Check> expected(boolean annEnabled, boolean customStream) {
        List<Check> checks = new ArrayList<>();
        checks.add(new Check("DECISIONS", "Coverage",
                customStream ? "Input decisions" : "Input decisions and duplicate retry", false));
        checks.add(new Check("REPAIRS", "Coverage",
                customStream ? "Coverage issues" : "Reversal correction interval", false));
        checks.add(new Check("CANONICAL", "Pipeline", "Lifecycle and deduplication", false));
        for (String id : Scenario.ONLINE_ALGORITHMS) {
            checks.add(new Check(id, "Flink", label(id), false));
        }
        checks.add(new Check(TWO_HOP, "Flink", "Two-hop neighborhood sketch", false));
        checks.add(new Check("EDGE_CDC", "Pipeline",
                customStream ? "Graph edge projection" : "Transfer and device edge deactivations", false));
        for (String id : Scenario.GRAPH_ALGORITHMS) {
            checks.add(new Check(id, "Oracle", label(id), false));
        }
        if (annEnabled) {
            checks.add(new Check(ANN, "Oracle", "Oracle nearest-neighbor distance", false));
        }
        checks.add(new Check("ORACLE_GRAPH", "Pipeline", "Oracle property graph query", false));
        checks.add(new Check("ORACLE_SIGNAL", "Pipeline", "Oracle signal lookup", false));
        checks.add(new Check("FEATURE_VECTOR", "Pipeline",
                customStream ? "Materialized feature vector" : "Combined online and graph vector", false));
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
        String mode = scenario == null ? "CUSTOM" : GUIDED_MODE;
        return snapshot(state, message, published, RunMetrics.empty(mode));
    }

    Snapshot snapshot(String state, String message, int published, RunMetrics run) {
        RunMetrics metrics = new RunMetrics(run.mode(), run.planned(), run.startedAt(), run.publishedBytes(),
                run.expectedClocks(), run.partitions(), outputs, algorithms, observedClocks(),
                run.publishElapsedMillis());
        Map<String, String> subjects = scenario == null
                ? (graphSubject == null ? Map.of() : Map.of("graph", graphSubject)) : scenario.subjects();
        return new Snapshot(runId, state, message, published, canonicalCount,
                lastEventTime, subjects, List.copyOf(transactions), checks(),
                Collections.unmodifiableMap(new LinkedHashMap<>(signals)), List.copyOf(changes.values()),
                oracleEdges, oracleSignal, graphSeed, oracleSeed, vector, metrics, List.copyOf(rejections),
                new Coverage(outcomes, firstPosts, reasons, decisions, issues));
    }

    int observedClocks() {
        return clockIds.size();
    }

    long observations() {
        return outputs.values().stream().mapToLong(Long::longValue).sum();
    }

    long firstEventTime() {
        return firstEventTime;
    }

    long lastEventTime() {
        return lastEventTime;
    }

    String graphSubject() {
        return graphSubject;
    }

    record Check(String id, String stage, String label, boolean observed) {}

    record RejectedRecord(String position, String reason) {}

    record Coverage(Map<String, Long> outcomes, int firstPosts, Map<String, Long> reasons,
                    List<InputDecision> decisions, List<CoverageIssue> issues) {
        Coverage {
            outcomes = Map.copyOf(outcomes);
            reasons = Map.copyOf(reasons);
            decisions = List.copyOf(decisions);
            issues = List.copyOf(issues);
        }
    }

    record RunMetrics(String mode, int planned, long startedAt, long publishedBytes, int expectedClocks,
                      Map<Integer, Long> partitions, Map<String, Long> outputs, Map<String, Long> algorithms,
                      int observedClocks, long publishElapsedMillis) {
        RunMetrics(String mode, int planned, long startedAt, long publishedBytes, int expectedClocks,
                   Map<Integer, Long> partitions, Map<String, Long> outputs, Map<String, Long> algorithms,
                   int observedClocks) {
            this(mode, planned, startedAt, publishedBytes, expectedClocks, partitions, outputs, algorithms,
                    observedClocks, 0);
        }

        RunMetrics {
            partitions = immutableSnapshot(partitions);
            outputs = immutableSnapshot(outputs);
            algorithms = immutableSnapshot(algorithms);
        }

        static RunMetrics empty(String mode) {
            return new RunMetrics(mode, 0, 0, 0, 0, Map.of(), Map.of(), Map.of(), 0);
        }

        private static <K> Map<K, Long> immutableSnapshot(Map<K, Long> values) {
            return Collections.unmodifiableMap(new LinkedHashMap<>(values));
        }
    }

    record Snapshot(String runId, String state, String message, int published, int canonical,
                    long asOf, Map<String, String> subjects, List<TransactionEvent> transactions,
                    List<Check> checks, Map<String, Signal> signals, List<GraphEdge> edgeChanges,
                    List<GraphEdge> oracleEdges, Signal oracleSignal, Signal graphSeed, Signal oracleSeed,
                    FeatureVector vector, RunMetrics metrics,
                    List<RejectedRecord> rejections, Coverage coverage) {
        static Snapshot beforeRun(String id, String state, String message, boolean annEnabled) {
            return beforeRun(id, state, message, annEnabled, RunMetrics.empty(GUIDED_MODE));
        }

        static Snapshot beforeRun(String id, String state, String message, boolean annEnabled, String mode) {
            return beforeRun(id, state, message, annEnabled, RunMetrics.empty(mode));
        }

        static Snapshot beforeRun(String id, String state, String message, boolean annEnabled, RunMetrics metrics) {
            boolean customStream = !GUIDED_MODE.equalsIgnoreCase(metrics.mode());
            return new Snapshot(id, state, message, 0, 0, 0, Map.of(), List.of(), expected(annEnabled, customStream),
                    Map.of(), List.of(), List.of(), null, null, null, null, metrics, List.of(),
                    new Coverage(Map.of(), 0, Map.of(), List.of(), List.of()));
        }
    }
}
