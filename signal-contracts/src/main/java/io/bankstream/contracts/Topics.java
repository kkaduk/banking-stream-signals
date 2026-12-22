package io.bankstream.contracts;

public final class Topics {
    public static final String DECISIONS = "transactions.decisions.v1";
    public static final String REPAIRS = "signals.repair.v1";
    public static final String RAW = "transactions.raw.v1";
    public static final String TRANSACTIONS = "transactions.canonical.v1";
    public static final String EDGES = "graph.edges.v1";
    public static final String SIGNALS = "signals.online.v1";
    public static final String GRAPH_SIGNALS = "signals.graph.v1";
    public static final String FEATURES = "signals.features.v1";
    public static final String REJECTED = "transactions.rejected.v1";

    private Topics() {}
}
