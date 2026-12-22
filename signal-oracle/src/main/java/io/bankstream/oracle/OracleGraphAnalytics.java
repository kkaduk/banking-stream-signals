package io.bankstream.oracle;

import io.bankstream.contracts.Signal;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.TreeMap;

public final class OracleGraphAnalytics {
    private static final String TAINT = "GRAPH_TAINT";
    private static final String LANDMARK = "GRAPH_LANDMARK_DISTANCE";
    private static final String PAGERANK = "GRAPH_PERSONALIZED_PAGERANK";
    private static final String LABEL = "GRAPH_TEMPORAL_LABEL";
    private static final String EMBEDDING = "GRAPH_EMBEDDING";
    private static final String TAINT_TARGET = "GRAPH_TAINT_TARGET";
    private static final String PAGERANK_TARGET = "GRAPH_PAGERANK_TARGET";
    private static final String LANDMARK_TARGET = "GRAPH_LANDMARK_TARGET";
    private static final Set<String> BUILTIN_NAMES = Set.of(TAINT, LANDMARK, PAGERANK, LABEL, EMBEDDING,
            TAINT_TARGET, PAGERANK_TARGET, LANDMARK_TARGET);
    private static final int EVIDENCE_LIMIT = 24;
    private static final int TARGET_SIGNAL_LIMIT = 8;
    private static final double MIN_PROPAGATED_SCORE = 0.01;
    private static final double DAMPING = 0.85;
    private static final double CONVERGENCE_EPSILON = 0.0001;

    private final OracleSignalStore store;
    private final GraphBounds bounds;
    private final boolean annEnabled;
    private final List<WarmGraphDetector> extensions;

    public OracleGraphAnalytics(OracleSignalStore store, int maxHops, int maxVertices, int maxNeighbors, int rounds,
                                long lookbackMs, boolean annEnabled) {
        this(store, maxHops, maxVertices, maxNeighbors, rounds, lookbackMs, annEnabled,
                ServiceLoader.load(WarmGraphDetector.class).stream().map(ServiceLoader.Provider::get).toList());
    }

    public OracleGraphAnalytics(OracleSignalStore store, int maxHops, int maxVertices, int maxNeighbors, int rounds,
                                long lookbackMs, boolean annEnabled, List<WarmGraphDetector> extensions) {
        this.store = Objects.requireNonNull(store);
        this.bounds = new GraphBounds(maxHops, maxVertices, maxNeighbors, rounds, lookbackMs);
        this.annEnabled = annEnabled;
        this.extensions = List.copyOf(extensions);
        Set<String> names = new HashSet<>(BUILTIN_NAMES);
        for (WarmGraphDetector detector : this.extensions) {
            String name = detector.algorithm();
            if (name == null || !name.matches("[A-Z][A-Z0-9_]{0,99}") || !names.add(name)) {
                throw new IllegalArgumentException("Invalid or duplicate warm graph detector name: " + name);
            }
        }
    }

    public record Analysis(List<Signal> signals, float[] embedding) {}

    public List<Signal> analyze(Signal seed) throws SQLException {
        return prepare(seed).signals();
    }

    public Analysis prepare(Signal seed) throws SQLException {
        if (!seed.active()) {
            return new Analysis(List.of(), null);
        }
        GraphSample graph = store.sample(seed.subjectId(), Math.max(0, seed.eventTime() - bounds.lookbackMs()),
                seed.eventTime(), bounds);
        return prepare(seed, graph);
    }

    List<Signal> analyze(Signal seed, GraphSample graph) throws SQLException {
        return prepare(seed, graph).signals();
    }

    private Analysis prepare(Signal seed, GraphSample graph) throws SQLException {
        float[] vector = null;
        if (!seed.active()) {
            return new Analysis(List.of(), null);
        }
        List<Signal> signals = new ArrayList<>();
        if (graph.distances().size() > 1) {
            WeightedGraph weights = weight(graph, seed.eventTime());
            taint(seed, graph, weights, signals);
            landmarks(seed, graph, signals);
            rank(seed, graph, weights, signals);
            signals.add(labels(seed, graph, weights));
            float[] embedding = structuralEmbedding(graph, weights);
            Signal summary = embeddings(seed, graph, embedding);
            signals.add(summary);
            if (annEnabled && summary.features().get("localStructureNorm") > 0) {
                vector = embedding;
            }
        }
        for (WarmGraphDetector extension : extensions) {
            List<WarmGraphDetector.Finding> findings = extension.detect(seed, graph);
            for (WarmGraphDetector.Finding finding : findings.stream().limit(TARGET_SIGNAL_LIMIT).toList()) {
                signals.add(targetSignal(seed, extension.algorithm(), finding.subjectId(), finding.features(),
                        finding.evidence(), graph.truncated() || findings.size() > TARGET_SIGNAL_LIMIT));
            }
        }
        return new Analysis(List.copyOf(signals), vector);
    }

    private void taint(Signal seed, GraphSample graph, WeightedGraph weights, List<Signal> signals) {
        Map<String, PathScore> strongest = new TreeMap<>();
        Map<String, PathScore> frontier = Map.of(graph.seed(), new PathScore(1, List.of()));
        for (int hop = 0; hop < bounds.maxHops() && !frontier.isEmpty(); hop++) {
            Map<String, PathScore> next = new TreeMap<>();
            frontier.forEach((source, path) -> weights.arcs().get(source).forEach(arc -> {
                if (arc.target().equals(graph.seed())) {
                    return;
                }
                double score = path.value() * arc.weight() * 0.5;
                if (score < MIN_PROPAGATED_SCORE) {
                    return;
                }
                List<String> evidence = new ArrayList<>(path.evidence());
                evidence.add(arc.transactionId());
                next.merge(arc.target(), new PathScore(score, evidence), OracleGraphAnalytics::stronger);
            }));
            next.forEach((target, score) -> strongest.merge(target, score, OracleGraphAnalytics::stronger));
            frontier = next;
        }
        PathScore peak = strongest.values().stream().max(Comparator.comparingDouble(PathScore::value))
                .orElse(new PathScore(0, List.of()));
        signals.add(signal(seed, TAINT, Map.of("maxPropagatedScore", peak.value(),
                "reachableSubjects", (double) strongest.size()), peak.evidence(), graph.truncated()));
        strongest.entrySet().stream()
                .sorted(Map.Entry.<String, PathScore>comparingByValue(Comparator.comparingDouble(PathScore::value))
                        .reversed().thenComparing(Map.Entry.comparingByKey()))
                .limit(TARGET_SIGNAL_LIMIT)
                .forEach(candidate -> signals.add(targetSignal(seed, TAINT_TARGET, candidate.getKey(),
                        Map.of("propagatedScore", candidate.getValue().value()), candidate.getValue().evidence(),
                        graph.truncated())));
    }

    private static PathScore stronger(PathScore left, PathScore right) {
        return left.value() >= right.value() ? left : right;
    }

    private void landmarks(Signal seed, GraphSample graph, List<Signal> signals) {
        Map.Entry<String, Integer> farthest = graph.distances().entrySet().stream()
                .max(Map.Entry.<String, Integer>comparingByValue().thenComparing(Map.Entry.comparingByKey()))
                .orElseThrow();
        long oneHop = graph.distances().values().stream().filter(distance -> distance == 1).count();
        signals.add(signal(seed, LANDMARK, Map.of("landmarkReach", (double) graph.distances().size() - 1,
                "oneHopSubjects", (double) oneHop, "maxObservedDistance", farthest.getValue().doubleValue()),
                graph.pathEvidence(farthest.getKey()), graph.truncated()));
        graph.distances().entrySet().stream().filter(candidate -> !candidate.getKey().equals(graph.seed()))
                .sorted(Map.Entry.<String, Integer>comparingByValue().thenComparing(Map.Entry.comparingByKey()))
                .limit(TARGET_SIGNAL_LIMIT)
                .forEach(candidate -> signals.add(targetSignal(seed, LANDMARK_TARGET, candidate.getKey(),
                        Map.of("distanceFromSeed", candidate.getValue().doubleValue()),
                        graph.pathEvidence(candidate.getKey()), graph.truncated())));
    }

    private void rank(Signal seed, GraphSample graph, WeightedGraph weights, List<Signal> signals) {
        Map<String, Double> scores = Map.of(graph.seed(), 1.0);
        double residual = 1;
        int iteration = 0;
        while (iteration < bounds.rounds() && residual > CONVERGENCE_EPSILON) {
            Map<String, Double> next = new TreeMap<>();
            next.put(graph.seed(), 1 - DAMPING);
            scores.forEach((source, probability) -> {
                List<WeightedArc> arcs = weights.arcs().get(source);
                double outgoingMass = probability * DAMPING;
                if (arcs.isEmpty()) {
                    next.merge(graph.seed(), outgoingMass, Double::sum);
                } else {
                    double total = weights.totals().get(source);
                    for (WeightedArc arc : arcs) {
                        next.merge(arc.target(), outgoingMass * arc.weight() / total, Double::sum);
                    }
                }
            });
            residual = 0;
            for (String id : graph.distances().keySet()) {
                residual += Math.abs(scores.getOrDefault(id, 0.0) - next.getOrDefault(id, 0.0));
            }
            scores = next;
            iteration++;
        }
        Map.Entry<String, Double> peak = scores.entrySet().stream()
                .filter(row -> !row.getKey().equals(graph.seed()))
                .max(Map.Entry.<String, Double>comparingByValue().thenComparing(Map.Entry.comparingByKey()))
                .orElse(Map.entry(graph.seed(), 0.0));
        signals.add(signal(seed, PAGERANK, Map.of("seedRank", scores.getOrDefault(graph.seed(), 0.0),
                "maxNeighborRank", peak.getValue(), "l1Residual", residual, "iterations", (double) iteration),
                graph.pathEvidence(peak.getKey()), graph.truncated()));
        double convergenceResidual = residual;
        scores.entrySet().stream().filter(candidate -> !candidate.getKey().equals(graph.seed()))
                .sorted(Map.Entry.<String, Double>comparingByValue().reversed().thenComparing(Map.Entry.comparingByKey()))
                .limit(TARGET_SIGNAL_LIMIT)
                .forEach(candidate -> signals.add(targetSignal(seed, PAGERANK_TARGET, candidate.getKey(),
                        Map.of("personalizedRank", candidate.getValue(), "l1Residual", convergenceResidual),
                        graph.pathEvidence(candidate.getKey()), graph.truncated())));
    }

    private Signal labels(Signal seed, GraphSample graph, WeightedGraph weights) {
        Map<String, String> labels = new TreeMap<>();
        for (String id : graph.distances().keySet()) {
            labels.put(id, id);
        }
        int changes = labels.size();
        int iteration = 0;
        while (iteration < bounds.rounds() && changes != 0) {
            changes = 0;
            for (Map.Entry<String, String> vertex : labels.entrySet()) {
                Map<String, Double> votes = new TreeMap<>();
                for (WeightedArc arc : weights.arcs().get(vertex.getKey())) {
                    votes.merge(labels.get(arc.target()), arc.weight(), Double::sum);
                }
                String label = vertex.getValue();
                double retainedVote = votes.getOrDefault(label, 0.0) + weights.totals().get(vertex.getKey()) * 0.1;
                Map.Entry<String, Double> best = votes.entrySet().stream()
                        .max(Map.Entry.<String, Double>comparingByValue().thenComparing(Map.Entry.comparingByKey()))
                        .orElse(Map.entry(label, 0.0));
                if (best.getValue() > retainedVote && !best.getKey().equals(label)) {
                    changes++;
                    label = best.getKey();
                }
                vertex.setValue(label);
            }
            iteration++;
        }
        String chosen = labels.get(graph.seed());
        long members = labels.values().stream().filter(chosen::equals).count();
        return signal(seed, LABEL, Map.of("localCommunitySize", (double) members,
                "changesLastRound", (double) changes, "iterations", (double) iteration), graph.pathEvidence(chosen),
                graph.truncated());
    }

    private Signal embeddings(Signal seed, GraphSample graph, float[] vector) throws SQLException {
        double norm = 0;
        for (float value : vector) {
            norm += value * value;
        }
        Map<String, Double> features = new LinkedHashMap<>();
        features.put("embeddingDimensions", (double) vector.length);
        features.put("localStructureNorm", Math.sqrt(norm));
        List<String> evidence = new ArrayList<>();
        if (annEnabled && norm > 0) {
            Optional<OracleSignalStore.SimilarEntity> match = store.compare(seed.subjectId(),
                    seed.eventTime(), vector);
            match.ifPresent(neighbor -> {
                features.put("nearestOtherSubjectCosineDistance", neighbor.distance());
                evidence.add(neighbor.subject());
            });
        }
        return signal(seed, EMBEDDING, features, evidence, graph.truncated());
    }

    private static float[] structuralEmbedding(GraphSample graph, WeightedGraph weights) {
        Map<String, float[]> initial = new LinkedHashMap<>();
        weights.arcs().forEach((entity, arcs) -> {
            float[] vector = new float[32];
            add(vector, "vertex/" + entityType(entity), 1.0);
            add(vector, "degree/" + Integer.numberOfLeadingZeros(arcs.size()), 1.0);
            for (WeightedArc arc : arcs) {
                add(vector, arc.relationship() + "/" + entityType(arc.target()), arc.weight());
            }
            initial.put(entity, vector);
        });
        Map<String, float[]> previous = initial;
        for (int hop = 0; hop < 2; hop++) {
            Map<String, float[]> next = new LinkedHashMap<>();
            for (Map.Entry<String, List<WeightedArc>> vertex : weights.arcs().entrySet()) {
                String entity = vertex.getKey();
                float[] vector = Arrays.copyOf(initial.get(entity), 32);
                for (WeightedArc arc : vertex.getValue()) {
                    float[] neighbor = previous.get(arc.target());
                    double weight = 0.5 * arc.weight() / weights.totals().get(entity);
                    for (int dimension = 0; dimension < vector.length; dimension++) {
                        vector[dimension] += (float) (neighbor[dimension] * weight);
                    }
                }
                next.put(entity, vector);
            }
            previous = next;
        }
        return previous.get(graph.seed());
    }

    private static void add(float[] vector, String token, double amount) {
        int hash = token.hashCode();
        float signedAmount = (hash & 32) == 0 ? (float) amount : (float) -amount;
        vector[hash & 31] += signedAmount;
    }

    private static String entityType(String entity) {
        int delimiter = entity.indexOf(':');
        return delimiter > 0 ? entity.substring(0, delimiter) : "ENTITY";
    }

    private WeightedGraph weight(GraphSample graph, long asOf) {
        Map<String, List<WeightedArc>> arcs = new LinkedHashMap<>();
        Map<String, Double> totals = new LinkedHashMap<>();
        graph.adjacency().forEach((source, edges) -> {
            List<WeightedArc> outgoing = new ArrayList<>();
            double total = 0;
            for (GraphSample.Neighbor neighbor : edges) {
                String relationship = neighbor.edge().relationship();
                double confidence = switch (relationship) {
                    case "TRANSFER" -> 0.95;
                    case "SHARED_CARD" -> 0.85;
                    case "SHARED_DEVICE" -> 0.60;
                    case "SHARED_IP", "SHARED_MERCHANT" -> 0.15;
                    default -> 0.25;
                };
                double decay = Math.exp(-Math.log(2) * (asOf - neighbor.edge().eventTime()) / bounds.lookbackMs());
                double current = confidence * decay;
                outgoing.add(new WeightedArc(neighbor.target(), relationship, neighbor.edge().transactionId(),
                        current));
                total += current;
            }
            arcs.put(source, List.copyOf(outgoing));
            totals.put(source, total);
        });
        return new WeightedGraph(arcs, totals);
    }

    private static Signal signal(Signal seed, String algorithm, Map<String, Double> metrics,
                                 List<String> graphEvidence, boolean truncated) {
        return targetSignal(seed, algorithm, seed.subjectId(), metrics, graphEvidence, truncated);
    }

    private static Signal targetSignal(Signal seed, String algorithm, String subject, Map<String, Double> metrics,
                                       List<String> graphEvidence, boolean truncated) {
        LinkedHashSet<String> evidence = new LinkedHashSet<>(graphEvidence);
        evidence.addAll(seed.evidence());
        String id = "GRAPH:" + algorithm + ":" + hash(seed.signalId() + "\u0000" + subject);
        return new Signal(id, algorithm, subject, seed.transactionId(), seed.eventTime(), seed.revision(),
                true, metrics, evidence.stream().limit(EVIDENCE_LIMIT).toList(), truncated || seed.truncated(), seed.scope());
    }

    private static String hash(String input) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException failure) {
            throw new IllegalStateException("Java SHA-256 support is required", failure);
        }
    }

    private record WeightedArc(String target, String relationship, String transactionId, double weight) {
    }

    private record WeightedGraph(Map<String, List<WeightedArc>> arcs, Map<String, Double> totals) {
    }

    private record PathScore(double value, List<String> evidence) {
    }
}
