package io.bankstream.oracle;

import io.bankstream.contracts.CoverageIssue;
import io.bankstream.contracts.GraphEdge;
import io.bankstream.contracts.InputDecision;
import io.bankstream.contracts.Json;
import io.bankstream.contracts.Signal;
import io.bankstream.contracts.Topics;
import io.bankstream.contracts.TransactionEvent;
import java.io.StringReader;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.UUID;

/** One transaction per partition slice. No SQL round trips per received record. */
public final class ProjectionStore {
    private final OracleSignalStore store;

    public ProjectionStore(OracleSignalStore store) {
        this.store = store;
    }

    public record Cursor(String topic, int partition, long next, long fence) {}
    public record Result(Cursor cursor, int written, int quarantined) {}
    public record Rejection(String topic, int partition, long offset, long kafkaTimestamp, String reason) {
        public String identity() { return topic + ":" + partition + ":" + offset; }
    }

    public record Delivery(long offset, long timestamp, String id, Long revision, Long eventTime,
                           String outcome, String payload) {
        public static Delivery decode(String topic, long offset, long timestamp, byte[] bytes) {
            if (Topics.RAW.equals(topic)) {
                // Prefix distinguishes an empty byte array from a tombstone in Oracle.
                return new Delivery(offset, timestamp, null, null, null, "ARCHIVED",
                        bytes == null ? "NULL" : "BASE64:" + Base64.getEncoder().encodeToString(bytes));
            }
            try {
                String body = bytes == null ? null :
                        StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
                return switch (topic) {
                    case Topics.TRANSACTIONS -> {
                        TransactionEvent t = Json.read(body, TransactionEvent.class);
                        yield new Delivery(offset, timestamp, t.transactionId(), t.revision(), t.eventTime(), "OK", body);
                    }
                    case Topics.EDGES -> {
                        GraphEdge e = Json.read(body, GraphEdge.class);
                        yield new Delivery(offset, timestamp, e.edgeId(), e.revision(), e.eventTime(), "OK", body);
                    }
                    case Topics.SIGNALS, Topics.GRAPH_SIGNALS -> {
                        Signal s = Json.read(body, Signal.class);
                        boolean wrong = topic.equals(Topics.SIGNALS) == s.signalId().startsWith("GRAPH:");
                        yield new Delivery(offset, timestamp, s.signalId(), s.revision(), s.eventTime(),
                                wrong ? "WRONG_TOPIC" : "OK", body);
                    }
                    case Topics.DECISIONS -> {
                        InputDecision d = Json.read(body, InputDecision.class);
                        yield new Delivery(offset, timestamp, d.position(), null,
                                d.transaction() == null ? null : d.transaction().eventTime(), d.outcome(), body);
                    }
                    case Topics.REPAIRS -> {
                        CoverageIssue issue = Json.read(body, CoverageIssue.class);
                        yield new Delivery(offset, timestamp, issue.affectedKey(), null, issue.fromMs(), "COVERAGE", body);
                    }
                    default -> throw new IllegalStateException("Unsupported projection topic");
                };
            } catch (IllegalArgumentException | CharacterCodingException ex) {
                // Keep invalid bytes under database access controls. Never log the body.
                return new Delivery(offset, timestamp, null, null, null, "INVALID_WIRE_RECORD",
                        bytes == null ? null : Base64.getEncoder().encodeToString(bytes));
            }
        }
    }

    /** Bind an offset namespace once. Recreated topics require explicit recovery. */
    public void bind(String topic, String clusterId, String topicId) throws SQLException {
        store.write(c -> {
            store.update(c, """
                    MERGE INTO bs_source_topic t USING (SELECT ? topic FROM dual) i ON (t.topic=i.topic)
                    WHEN NOT MATCHED THEN INSERT(topic,cluster_id,topic_id) VALUES(i.topic,?,?)
                    """, topic, clusterId, topicId);
            try (PreparedStatement query = store.statement(c, """
                    SELECT 1 FROM bs_source_topic WHERE topic=? AND cluster_id=? AND topic_id=?
                    """, topic, clusterId, topicId); ResultSet rows = query.executeQuery()) {
                if (!rows.next()) {
                    throw new SQLException("Kafka source identity changed");
                }
            }
            return null;
        });
    }

    public Cursor claim(String topic, int partition, long earliest, long end, Long committed) throws SQLException {
        return store.write(c -> {
            store.update(c, """
                    MERGE INTO bs_partition_progress p USING (SELECT ? topic, ? partition_id FROM dual) i
                    ON (p.topic=i.topic AND p.partition_id=i.partition_id)
                    WHEN MATCHED THEN UPDATE SET p.fence=p.fence+1
                    WHEN NOT MATCHED THEN INSERT (topic,partition_id,start_offset,next_offset,fence)
                      VALUES(i.topic,i.partition_id,?,?,1)
                    """, topic, partition, earliest, earliest);
            try (PreparedStatement query = store.statement(c, """
                    SELECT next_offset,fence,start_offset FROM bs_partition_progress WHERE topic=? AND partition_id=?
                    """, topic, partition); ResultSet row = query.executeQuery()) {
                row.next();
                long next = row.getLong(1);
                // Bootstrap by replaying the complete retained interval, even on an upgrade.
                if (next < earliest || next > end || (committed != null && (committed < earliest || committed > end))) {
                    throw new SQLException("Offset outside retained partition history");
                }
                return new Cursor(topic, partition, next, row.getLong(2));
            }
        });
    }

    public Result project(Cursor cursor, long next, List<Delivery> deliveries) throws SQLException {
        long previous = cursor.next() - 1;
        for (Delivery item : deliveries) {
            if (item.offset() <= previous || item.offset() >= next) {
                throw new IllegalArgumentException("Unordered or out-of-range partition slice");
            }
            previous = item.offset();
        }
        if (next <= cursor.next()) {
            throw new IllegalArgumentException("Partition must advance");
        }
        String batch = UUID.randomUUID().toString();
        String input = Json.write(deliveries);
        return store.write(c -> {
            if (store.update(c, """
                    UPDATE bs_partition_progress SET next_offset=?, advanced_at=SYSTIMESTAMP
                    WHERE topic=? AND partition_id=? AND next_offset=? AND fence=?
                    """, next, cursor.topic(), cursor.partition(), cursor.next(), cursor.fence()) != 1) {
                throw new SQLException("Stale partition assignment or unexpected next offset");
            }
            Cursor advanced = new Cursor(cursor.topic(), cursor.partition(), next, cursor.fence());
            if (deliveries.isEmpty()) {
                return new Result(advanced, 0, 0); // Kafka control records can advance the consumer position.
            }
            try (PreparedStatement insert = store.statement(c, """
                    INSERT INTO bs_delivery(topic,partition_id,batch_id,kafka_offset,kafka_time_ms,
                                           entity_id,revision,event_time_ms,outcome,payload)
                    SELECT ?,?,?,j.pos,j.ts,j.id,j.rev,j.at_ms,j.result_code,j.body
                    FROM JSON_TABLE(?, '$[*]' ERROR ON ERROR COLUMNS (
                      pos NUMBER PATH '$.offset', ts NUMBER PATH '$.timestamp', id VARCHAR2(256 CHAR) PATH '$.id',
                      rev NUMBER PATH '$.revision', at_ms NUMBER PATH '$.eventTime',
                      result_code VARCHAR2(40 CHAR) PATH '$.outcome', body CLOB PATH '$.payload')) j
                    """, cursor.topic(), cursor.partition(), batch)) {
                // Keep the JSON_TABLE bind a CLOB even when a batch exceeds the SQL string limit.
                insert.setClob(4, new StringReader(input), input.length());
                if (insert.executeUpdate() != deliveries.size()) {
                    throw new SQLException("Incomplete delivery journal");
                }
            }
            int written = switch (cursor.topic()) {
                case Topics.SIGNALS, Topics.GRAPH_SIGNALS -> signals(c, batch);
                case Topics.TRANSACTIONS -> store.update(c, TRANSACTIONS, batch);
                case Topics.EDGES -> {
                    store.update(c, VERTICES, batch);
                    yield store.update(c, EDGES, batch);
                }
                case Topics.RAW, Topics.DECISIONS, Topics.REPAIRS ->
                        (int) deliveries.stream().filter(d -> !d.outcome().startsWith("INVALID")).count();
                default -> throw new SQLException("Unknown topic");
            };
            int quarantined = store.update(c, """
                    INSERT INTO bs_repair(topic,partition_id,kafka_offset,reason)
                    SELECT topic,partition_id,kafka_offset,outcome FROM bs_delivery
                    WHERE batch_id=? AND outcome IN ('INVALID_WIRE_RECORD','PAYLOAD_CONFLICT','WRONG_TOPIC','INVALID')
                    """, batch);
            if (Topics.REPAIRS.equals(cursor.topic())) {
                store.update(c, """
                        INSERT INTO bs_repair(topic,partition_id,kafka_offset,reason,notified_at)
                        SELECT topic,partition_id,kafka_offset,JSON_VALUE(payload,'$.reason'),SYSTIMESTAMP
                        FROM bs_delivery WHERE batch_id=? AND outcome='COVERAGE'
                        """, batch);
            }
            return new Result(advanced, written, quarantined);
        });
    }

    private int signals(Connection c, String batch) throws SQLException {
        // The first physical occurrence wins within a batch. Compare every subsequent
        // delivery with the immutable winner, even if a newer revision already exists.
        int inserted = store.update(c, """
                MERGE INTO bs_signal_revision r USING (
                  SELECT entity_id,revision,payload FROM (
                    SELECT d.*, ROW_NUMBER() OVER (PARTITION BY entity_id,revision ORDER BY kafka_offset) rn
                    FROM bs_delivery d WHERE batch_id=? AND outcome='OK'
                  ) WHERE rn=1
                ) i ON (r.signal_id=i.entity_id AND r.revision=i.revision)
                WHEN NOT MATCHED THEN INSERT (signal_id,revision,payload) VALUES(i.entity_id,i.revision,i.payload)
                """, batch);
        store.update(c, """
                UPDATE bs_delivery d SET outcome='PAYLOAD_CONFLICT'
                WHERE batch_id=? AND outcome='OK' AND EXISTS (
                  SELECT 1 FROM bs_signal_revision r WHERE r.signal_id=d.entity_id AND r.revision=d.revision
                    AND NOT JSON_EQUAL(d.payload,r.payload ERROR ON ERROR))
                """, batch);
        store.update(c, """
                MERGE INTO bs_signal_current t USING (
                  SELECT entity_id,revision,event_time_ms,
                    JSON_VALUE(payload,'$.algorithm') algorithm, JSON_VALUE(payload,'$.subjectId') subject_id,
                    CASE JSON_VALUE(payload,'$.active') WHEN 'true' THEN 1 ELSE 0 END active,
                    JSON_VALUE(payload,'$.scope') feature_scope
                  FROM (""" + LATEST + """
                  ) WHERE rn=1
                ) i ON (t.signal_id=i.entity_id)
                WHEN MATCHED THEN UPDATE SET t.revision=i.revision,t.event_time_ms=i.event_time_ms,
                  t.algorithm=i.algorithm,t.subject_id=i.subject_id,t.feature_scope=i.feature_scope,
                  t.active=i.active,t.updated_at=SYSTIMESTAMP WHERE t.revision<i.revision
                WHEN NOT MATCHED THEN INSERT(signal_id,revision,event_time_ms,algorithm,subject_id,feature_scope,active)
                  VALUES(i.entity_id,i.revision,i.event_time_ms,i.algorithm,i.subject_id,i.feature_scope,i.active)
                """, batch);
        return inserted;
    }

    private static final String LATEST = """
            SELECT d.*,ROW_NUMBER() OVER(PARTITION BY entity_id ORDER BY revision DESC,kafka_offset) rn
            FROM bs_delivery d WHERE batch_id=? AND outcome='OK'
            """;
    private static final String TRANSACTIONS = """
            MERGE INTO bs_transaction t USING (SELECT * FROM (
            """ + LATEST + """
            ) WHERE rn=1) i ON (t.transaction_id=i.entity_id)
            WHEN MATCHED THEN UPDATE SET t.revision=i.revision,t.event_time_ms=i.event_time_ms,t.payload=i.payload
              WHERE t.revision<i.revision
            WHEN NOT MATCHED THEN INSERT(transaction_id,revision,event_time_ms,payload)
              VALUES(i.entity_id,i.revision,i.event_time_ms,i.payload)
            """;
    private static final String VERTICES = """
            MERGE INTO bs_vertex v USING (
              SELECT DISTINCT subject_id FROM (
                SELECT JSON_VALUE(payload,'$.sourceId') src,JSON_VALUE(payload,'$.targetId') dst
                FROM bs_delivery WHERE batch_id=? AND outcome='OK'
              ) UNPIVOT (subject_id FOR endpoint IN (src,dst)) ORDER BY subject_id
            ) i ON (v.entity_id=i.subject_id)
            WHEN NOT MATCHED THEN INSERT(entity_id) VALUES(i.subject_id)
            """;
    private static final String EDGES = """
            MERGE INTO bs_graph_edge t USING (
              SELECT entity_id,revision,event_time_ms,JSON_VALUE(payload,'$.transactionId') tx_id,
                JSON_VALUE(payload,'$.sourceId') src,JSON_VALUE(payload,'$.targetId') dst,
                JSON_VALUE(payload,'$.relationship') rel,
                CASE JSON_VALUE(payload,'$.active') WHEN 'true' THEN 1 ELSE 0 END active
              FROM (
            """ + LATEST + """
              ) WHERE rn=1
            ) i ON (t.edge_id=i.entity_id)
            WHEN MATCHED THEN UPDATE SET t.revision=i.revision,t.event_time_ms=i.event_time_ms,
              t.transaction_id=i.tx_id,t.source_id=i.src,t.target_id=i.dst,t.relationship=i.rel,t.active=i.active
              WHERE t.revision<i.revision
            WHEN NOT MATCHED THEN INSERT(edge_id,transaction_id,revision,event_time_ms,source_id,target_id,relationship,active)
              VALUES(i.entity_id,i.tx_id,i.revision,i.event_time_ms,i.src,i.dst,i.rel,i.active)
            """;

    public List<Rejection> unnotified(Cursor cursor) throws SQLException {
        return store.write(c -> {
            List<Rejection> rows = new ArrayList<>();
            try (PreparedStatement q = store.statement(c, """
                    SELECT kafka_offset, kafka_time_ms, reason FROM bs_repair JOIN bs_delivery
                    USING(topic,partition_id,kafka_offset)
                    WHERE topic=? AND partition_id=? AND notified_at IS NULL
                    ORDER BY kafka_offset FETCH FIRST 1000 ROWS ONLY
                    """, cursor.topic(), cursor.partition()); ResultSet r = q.executeQuery()) {
                while (r.next()) {
                    rows.add(new Rejection(cursor.topic(), cursor.partition(), r.getLong(1), r.getLong(2), r.getString(3)));
                }
            }
            return rows;
        });
    }

    public void notified(List<Rejection> rows) throws SQLException {
        store.write(c -> {
            try (PreparedStatement q = store.statement(c, """
                    UPDATE bs_repair SET notified_at=SYSTIMESTAMP
                    WHERE topic=? AND partition_id=? AND kafka_offset=? AND notified_at IS NULL
                    """)) {
                for (Rejection item : rows) {
                    q.setString(1, item.topic());
                    q.setInt(2, item.partition());
                    q.setLong(3, item.offset());
                    q.addBatch();
                }
                q.executeBatch();
            }
            return null;
        });
    }
}
