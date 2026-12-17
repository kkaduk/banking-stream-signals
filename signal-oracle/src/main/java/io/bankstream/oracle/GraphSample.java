package io.bankstream.oracle;

import io.bankstream.contracts.GraphEdge;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public record GraphSample(String seed, Map<String, List<Neighbor>> adjacency, Map<String, Integer> distances,
                          Map<String, Neighbor> predecessors, boolean truncated) {
    public record Neighbor(String origin, String target, GraphEdge edge) {
    }

    static GraphSample explore(String seed, GraphBounds bounds, NeighborSource neighbors) throws SQLException {
        Map<String, List<Neighbor>> adjacency = new LinkedHashMap<>();
        Map<String, Integer> distances = new LinkedHashMap<>();
        Map<String, Neighbor> paths = new LinkedHashMap<>();
        List<String> frontier = List.of(seed);
        distances.put(seed, 0);
        adjacency.put(seed, new ArrayList<>());
        boolean truncated = false;
        for (int depth = 1; depth <= bounds.maxHops() && !frontier.isEmpty(); depth++) {
            List<String> next = new ArrayList<>();
            Map<String, Integer> observations = new LinkedHashMap<>();
            for (Neighbor neighbor : neighbors.get(frontier)) {
                if (observations.merge(neighbor.origin(), 1, Integer::sum) > bounds.maxNeighbors()) {
                    truncated = true;
                    continue;
                }
                if (!distances.containsKey(neighbor.target())) {
                    if (distances.size() == bounds.maxVertices()) {
                        truncated = true;
                        continue;
                    }
                    distances.put(neighbor.target(), depth);
                    paths.put(neighbor.target(), neighbor);
                    adjacency.put(neighbor.target(), new ArrayList<>());
                    next.add(neighbor.target());
                }
                adjacency.get(neighbor.origin()).add(neighbor);
            }
            frontier = next;
        }
        adjacency.replaceAll((subject, edges) -> List.copyOf(edges));
        return new GraphSample(seed, Collections.unmodifiableMap(adjacency),
                Collections.unmodifiableMap(distances), Map.copyOf(paths), truncated);
    }

    public List<String> pathEvidence(String target) {
        List<String> result = new ArrayList<>();
        Neighbor step = predecessors.get(target);
        while (step != null) {
            result.add(step.edge().transactionId());
            step = predecessors.get(step.origin());
        }
        Collections.reverse(result);
        return List.copyOf(result);
    }

    @FunctionalInterface
    interface NeighborSource {
        List<Neighbor> get(List<String> frontier) throws SQLException;
    }

}
