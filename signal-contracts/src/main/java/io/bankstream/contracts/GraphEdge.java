package io.bankstream.contracts;

/** An append-only observation for a stable edge occurrence. Business time uses epoch milliseconds. */
public record GraphEdge(
        String edgeId,
        String transactionId,
        long revision,
        long eventTime,
        String sourceId,
        String targetId,
        String relationship,
        boolean active) {

    public GraphEdge {
        WireValues.token(edgeId, "edgeId", 256);
        WireValues.token(transactionId, "transactionId", 128);
        WireValues.revision(revision, eventTime);
        WireValues.token(sourceId, "sourceId", 160);
        WireValues.token(targetId, "targetId", 160);
        WireValues.token(relationship, "relationship", 64);
    }
}
