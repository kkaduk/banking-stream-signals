package io.bankstream.oracle;

record GraphBounds(int maxHops, int maxVertices, int maxNeighbors, int rounds, long lookbackMs) {
    GraphBounds {
        if (maxHops < 1 || maxHops > 8 || maxVertices < 2 || maxVertices > 512
                || maxNeighbors < 1 || maxNeighbors > 128 || rounds < 1 || rounds > 100 || lookbackMs < 1) {
            throw new IllegalArgumentException("Invalid graph hop, degree, vertex, round or lookback budget");
        }
    }
}
