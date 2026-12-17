package io.bankstream.oracle;

import io.bankstream.contracts.GraphEdge;
import io.bankstream.contracts.Signal;
import java.lang.reflect.Proxy;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import javax.sql.DataSource;

/** Replays emitted edge revisions through the real graph sample and analyzers, without a JDBC connection. */
public final class GraphFixture {
    private GraphFixture() {
    }

    public static Set<String> algorithms(Signal seed, Collection<GraphEdge> graphEdges) throws SQLException {
        long lookback = Duration.ofHours(24).toMillis();
        GraphBounds bounds = new GraphBounds(2, 128, 16, 8, lookback);
        List<GraphEdge> active = graphEdges.stream().filter(GraphEdge::active)
                .filter(edge -> edge.eventTime() >= seed.eventTime() - lookback && edge.eventTime() <= seed.eventTime())
                .toList();
        GraphSample graph = GraphSample.explore(seed.subjectId(), bounds, frontier -> {
            List<GraphSample.Neighbor> neighbors = new ArrayList<>();
            for (GraphEdge edge : active) {
                if (frontier.contains(edge.sourceId())) {
                    neighbors.add(new GraphSample.Neighbor(edge.sourceId(), edge.targetId(), edge));
                }
                if (!"TRANSFER".equals(edge.relationship()) && frontier.contains(edge.targetId())) {
                    neighbors.add(new GraphSample.Neighbor(edge.targetId(), edge.sourceId(), edge));
                }
            }
            neighbors.sort(Comparator.comparingLong((GraphSample.Neighbor item) -> item.edge().eventTime())
                    .reversed().thenComparing(item -> item.edge().edgeId()));
            return neighbors;
        });
        DataSource disabled = (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class}, (proxy, method, args) -> {
                    throw new UnsupportedOperationException("The graph fixture uses an in-memory sample");
                });
        OracleGraphAnalytics analytics = new OracleGraphAnalytics(new OracleSignalStore(disabled),
                bounds.maxHops(), bounds.maxVertices(), bounds.maxNeighbors(), bounds.rounds(), lookback, false);
        return analytics.analyze(seed, graph).stream().map(Signal::algorithm).collect(Collectors.toSet());
    }
}
