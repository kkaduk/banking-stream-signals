package io.bankstream.oracle;

import io.bankstream.contracts.GraphEdge;
import io.bankstream.contracts.Signal;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.lang.reflect.Proxy;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OracleGraphAnalyticsTest {
    private static final String A = "ACCOUNT:A";
    private static final String B = "ACCOUNT:B";
    private static final String C = "ACCOUNT:C";
    private static final long AS_OF = 120_000L;

    @Test
    void emitsSeededTargetScoresWithEvidenceAndNoReinforcementToOrigin() throws SQLException {
        GraphSample graph = sample(new GraphBounds(3, 10, 10, 30, 60_000),
                Map.of(A, List.of(edge(A, B, "a-to-b")),
                        B, List.of(edge(B, C, "b-to-c")),
                        C, List.of(edge(C, A, "c-to-a"))));
        List<Signal> result = analytics().analyze(seed(true), graph);
        Signal fromAtoB = find(result, "GRAPH_TAINT_TARGET", B);
        Signal fromAtoC = find(result, "GRAPH_TAINT_TARGET", C);
        Signal distance = find(result, "GRAPH_LANDMARK_TARGET", C);
        Signal rank = find(result, "GRAPH_PAGERANK_TARGET", B);

        assertEquals(0.475, fromAtoB.features().get("propagatedScore"), 0.000001);
        assertEquals(0.475 * 0.475, fromAtoC.features().get("propagatedScore"), 0.000001);
        assertTrue(fromAtoC.evidence().containsAll(List.of("a-to-b", "b-to-c", "seed-tx")));
        assertEquals(2.0, distance.features().get("distanceFromSeed"), 0.000001);
        assertTrue(rank.features().get("personalizedRank") > 0);
        assertFalse(result.stream().anyMatch(signal -> signal.algorithm().equals("GRAPH_TAINT_TARGET")
                && signal.subjectId().equals(A)));
        assertEquals(result, analytics().analyze(seed(true), graph));
    }

    @Test
    void propagatesCoverageWhenTheNeighborBudgetDropsAnObservation() throws SQLException {
        GraphSample graph = sample(new GraphBounds(3, 10, 1, 10, 60_000),
                Map.of(A, List.of(edge(A, B, "keep"), edge(A, C, "drop"))));
        assertEquals(Map.of(A, 0, B, 1), graph.distances());
        List<Signal> result = analytics().analyze(seed(true), graph);
        assertFalse(result.isEmpty());
        assertTrue(result.stream().allMatch(Signal::truncated));
    }

    @Test
    void inactiveSeedDoesNotAccessOracleAndEmitsNoActiveResults() throws SQLException {
        assertTrue(analytics().analyze(seed(false)).isEmpty());
    }

    @Test
    void extensionsShareSnapshotAndReceiveStableSignalIdentity() throws SQLException {
        GraphSample graph = sample(new GraphBounds(3, 10, 1, 10, 60_000),
                Map.of(A, List.of(edge(A, B, "keep"), edge(A, C, "drop"))));
        WarmGraphDetector extension = new WarmGraphDetector() {
            @Override
            public String algorithm() {
                return "CUSTOM_DEGREE";
            }

            @Override
            public List<Finding> detect(Signal seed, GraphSample snapshot) {
                return List.of(new Finding(seed.subjectId(),
                        Map.of("degree", (double) snapshot.adjacency().get(seed.subjectId()).size()), List.of()));
            }
        };
        OracleGraphAnalytics graphAnalytics = analytics(List.of(extension));
        Signal finding = find(graphAnalytics.analyze(seed(true), graph), "CUSTOM_DEGREE", A);
        assertEquals(1.0, finding.features().get("degree"), 0.000001);
        assertTrue(finding.truncated());
        assertEquals(finding, find(graphAnalytics.analyze(seed(true), graph), "CUSTOM_DEGREE", A));
    }

    private static Signal find(List<Signal> signals, String algorithm, String subject) {
        return signals.stream().filter(signal -> algorithm.equals(signal.algorithm())
                && subject.equals(signal.subjectId())).findFirst().orElseThrow();
    }

    private static GraphSample sample(GraphBounds bounds, Map<String, List<GraphSample.Neighbor>> edges)
            throws SQLException {
        return GraphSample.explore(A, bounds, frontier -> {
            List<GraphSample.Neighbor> result = new ArrayList<>();
            for (String vertex : frontier) {
                result.addAll(edges.getOrDefault(vertex, List.of()));
            }
            return result;
        });
    }

    private static GraphSample.Neighbor edge(String source, String target, String transactionId) {
        return new GraphSample.Neighbor(source, target, new GraphEdge("edge:" + transactionId, transactionId,
                1L, AS_OF, source, target, "TRANSFER", true));
    }

    private static Signal seed(boolean active) {
        return new Signal("seed-id", "FAN_IN", A, "seed-tx", AS_OF, 1, active, Map.of(), List.of("seed-tx"), false);
    }

    private static OracleGraphAnalytics analytics() {
        return analytics(List.of());
    }

    private static OracleGraphAnalytics analytics(List<WarmGraphDetector> extensions) {
        DataSource noDatabase = (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class}, (proxy, method, args) -> {
                    throw new AssertionError("This test must use the supplied graph sample");
                });
        return new OracleGraphAnalytics(new OracleSignalStore(noDatabase), 3, 20, 10, 30, 60_000, false, extensions);
    }
}
