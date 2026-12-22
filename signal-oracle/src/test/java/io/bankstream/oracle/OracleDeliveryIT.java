package io.bankstream.oracle;

import static org.junit.jupiter.api.Assertions.*;

import io.bankstream.contracts.GraphEdge;
import io.bankstream.contracts.Json;
import io.bankstream.contracts.Signal;
import io.bankstream.contracts.Topics;
import io.bankstream.contracts.TransactionEvent;
import io.bankstream.oracle.ProjectionStore.Delivery;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

/** Opt-in. Use a disposable 26ai schema with schema.sql and delivery.sql installed. */
class OracleDeliveryIT {
    private final String run = UUID.randomUUID().toString();
    private final int partition = ThreadLocalRandom.current().nextInt(10000, Integer.MAX_VALUE);
    private final DataSource db = (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(),
            new Class<?>[]{DataSource.class}, (proxy, method, args) -> DriverManager.getConnection(
                    System.getenv("IT_ORACLE_URL"), System.getenv("IT_ORACLE_USER"), System.getenv("IT_ORACLE_PASSWORD")));
    private final OracleSignalStore store = new OracleSignalStore(db);
    private final ProjectionStore projection = new ProjectionStore(store);

    private Delivery item(String topic, long offset, Object event) {
        return Delivery.decode(topic, offset, 100, Json.write(event).getBytes(StandardCharsets.UTF_8));
    }

    private Signal signal(long revision, boolean active) {
        return new Signal(run, "FAN_IN", "ACCOUNT:" + run, null, 100, revision, active,
                Map.of("count", 3.0), List.of("a", "b", "c"), false, "INCOMING:PLN");
    }

    @Test
    void acceptsLargeRawBatchesAndVerifiesTheirDecisions() throws Exception {
        var raw = projection.claim(Topics.RAW, partition, 0, 100, null);
        var decisions = projection.claim(Topics.DECISIONS, partition, 0, 100, null);
        var batch = java.util.stream.IntStream.range(0, 100)
                .mapToObj(i -> item(Topics.RAW, i, run.repeat(12))).toList();
        var results = java.util.stream.IntStream.range(0, 100)
                .mapToObj(i -> item(Topics.DECISIONS, i, new io.bankstream.contracts.InputDecision(
                        Topics.RAW + ":" + partition + ":" + i, 100, "INVALID", "INVALID_JSON_OR_FIELDS", null, false)))
                .toList();
        assertTrue(Json.write(batch).length() > 32767);
        assertEquals(100, projection.project(raw, 100, batch).written());
        projection.project(decisions, 100, results);
        var audit = new SignalAudit(store);
        assertTrue(audit.verify(audit.range(Topics.RAW, partition, 0, 100), 100, batch));
    }

    @Test
    void refusesReusedOffsetsAndIncompleteManifests() throws Exception {
        projection.bind(run, "cluster", "first");
        projection.bind(run, "cluster", "first");
        assertThrows(SQLException.class, () -> projection.bind(run, "cluster", "replacement"));
        assertThrows(SQLException.class, () -> projection.bind(run, "other", "first"));
        String topic = Topics.SIGNALS;
        var cursor = projection.claim(topic, partition, 1, 8, null);
        var one = item(topic, 1, signal(1, true));
        var two = item(topic, 5, signal(2, false));
        projection.project(cursor, 8, List.of(one, two));
        var audit = new SignalAudit(store);
        var range = audit.range(topic, partition, 1, 8);
        assertFalse(audit.verify(range, 8, List.of(two)));
        assertFalse(audit.verify(range, 8, List.of(one, item(topic, 3, signal(1, true)), two)));
        assertFalse(audit.verify(range, 8, List.of(item(topic, 1, signal(1, false)), two)));
        assertEquals(1, audit.range(topic, partition, 1, 8).from());
        assertTrue(audit.verify(range, 8, List.of(one, two)));
        assertEquals(8, audit.range(topic, partition, 1, 8).from());
    }

    @Test
    void journalsConflictsAndFencesAssignments() throws Exception {
        String topic = Topics.SIGNALS;
        var stale = projection.claim(topic, partition, 0, 10, null);
        var cursor = projection.claim(topic, partition, 0, 10, null);
        assertThrows(SQLException.class, () -> projection.project(stale, 1, List.of()));
        var result = projection.project(cursor, 8, List.of(
                item(topic, 0, signal(1, true)), item(topic, 2, signal(1, true)),
                item(topic, 3, signal(1, false)), item(topic, 4, signal(2, false)),
                Delivery.decode(topic, 5, 1, new byte[]{(byte) 0xff})));
        assertEquals(2, result.written());
        assertEquals(2, result.quarantined());
        assertEquals(signal(2, false), store.findSignal(run).orElseThrow());
        assertFalse(store.recordSignal(signal(1, true)));
        assertThrows(SQLException.class, () -> store.recordSignal(signal(1, false)));
        assertThrows(SQLException.class, () -> projection.project(cursor, 8, List.of()));
        var resumed = projection.claim(topic, partition, 0, 10, 0L);
        assertEquals(8, resumed.next());
        var pending = projection.unnotified(resumed);
        assertEquals(List.of("PAYLOAD_CONFLICT", "INVALID_WIRE_RECORD"),
                pending.stream().map(ProjectionStore.Rejection::reason).toList());
        projection.notified(pending);
        assertTrue(projection.unnotified(resumed).isEmpty());
        assertThrows(SQLException.class, () -> projection.claim(topic, partition, 9, 10, null));
        assertEquals(0, projection.project(resumed, 10, List.of(item(topic, 9, signal(1, true)))).written());
    }

    @Test
    void leasesAreExclusiveOrderedAndFenced() throws Exception {
        GraphQueue queue = new GraphQueue(store, 60000);
        GraphQueue competitor = new GraphQueue(store, 60000);
        var cursor = projection.claim(Topics.EDGES, partition, 0, 10, null);
        Map<Integer, Long> barrier = Map.of(partition, 5L);
        assertFalse(queue.covers(barrier));
        projection.project(cursor, 5, List.of());
        assertTrue(queue.covers(barrier));
        Signal seed = new Signal(run, "TEST" + partition, "ACCOUNT:" + run, null, 100, 1, true,
                Map.of(), List.of("tx"), false);
        store.recordSignal(seed);
        var claim = queue.seeds(seed.algorithm(), 0, 1).get(0);
        assertEquals(1, queue.pendingSeeds(seed.algorithm()));
        assertTrue(competitor.seeds(seed.algorithm(), 0, 1).isEmpty());
        Signal target = new Signal("GRAPH:" + run, "GRAPH_TAINT", seed.subjectId(), null, 100, 1, true,
                Map.of(), List.of("tx"), false);
        var result = new OracleGraphAnalytics.Analysis(List.of(target), new float[32]);
        assertFalse(competitor.stage(claim, result, barrier));
        try (var connection = db.getConnection(); var expire = connection.prepareStatement(
                "UPDATE bs_work_lease SET expires_at=SYSTIMESTAMP-INTERVAL '1' SECOND WHERE signal_id=?")) {
            expire.setString(1, run);
            assertEquals(1, expire.executeUpdate());
        }
        var reclaimed = competitor.seeds(seed.algorithm(), 0, 1).get(0);
        assertTrue(reclaimed.token() > claim.token());
        assertFalse(queue.stage(claim, result, barrier));
        assertTrue(competitor.stage(reclaimed, result, barrier));
        store.recordSignal(new Signal(run, seed.algorithm(), seed.subjectId(), null, 100, 2, false,
                Map.of(), List.of(), false));
        var withdrawn = queue.seeds(seed.algorithm(), 0, 1).get(0);
        assertTrue(queue.stage(withdrawn, new OracleGraphAnalytics.Analysis(List.of(), null), barrier));
        var first = queue.outbox(100).stream().filter(c -> c.signal().equals(target)).findFirst().orElseThrow();
        assertTrue(competitor.outbox(100).stream().noneMatch(c -> c.signal().signalId().equals(target.signalId())));
        assertFalse(competitor.published(first));
        assertTrue(queue.published(first));
        var second = competitor.outbox(100).stream().filter(c -> c.signal().signalId().equals(target.signalId()))
                .findFirst().orElseThrow();
        assertFalse(second.signal().active());
        assertEquals(2, second.signal().revision());
        assertTrue(competitor.published(second));
    }

    @Test
    void mergesRepeatedVerticesAndKeepsHighestRevision() throws Exception {
        String a = "ACCOUNT:" + run;
        GraphEdge edge = new GraphEdge(run, run, 1, 100, a, "ACCOUNT:B", "TRANSFER", true);
        GraphEdge reversal = new GraphEdge(run, run, 2, 200, a, "ACCOUNT:B", "TRANSFER", false);
        var c = projection.claim(Topics.EDGES, partition, 0, 5, null);
        var first = projection.project(c, 1, List.of(item(c.topic(), 0, edge)));
        assertEquals(List.of(edge), store.neighborhood(a, 0, 300, 10));
        projection.project(first.cursor(), 4, List.of(item(c.topic(), 1, reversal), item(c.topic(), 2, edge)));
        assertTrue(store.neighborhood(a, 0, 300, 10).isEmpty());
        var tx = new TransactionEvent(run, 1, 100, run, "B", 220, "USD", "POSTED", null, null, null, null);
        var t = projection.claim(Topics.TRANSACTIONS, partition, 0, 2, null);
        assertEquals(1, projection.project(t, 2, List.of(item(t.topic(), 0, tx), item(t.topic(), 1, tx))).written());
        assertFalse(store.recordTransaction(tx));
    }
}
