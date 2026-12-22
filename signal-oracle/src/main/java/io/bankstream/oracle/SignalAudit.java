package io.bankstream.oracle;

import io.bankstream.contracts.Json;
import io.bankstream.contracts.Topics;
import io.bankstream.oracle.ProjectionStore.Delivery;
import java.io.StringReader;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;

/** Independent replay of physical positions against the delivery and revision journals. */
public final class SignalAudit {
    private final OracleSignalStore store;

    public SignalAudit(OracleSignalStore store) {
        this.store = store;
    }

    public long openRepairs() throws SQLException {
        return store.write(c -> {
            try (PreparedStatement q = store.statement(c, "SELECT COUNT(*) FROM bs_repair WHERE resolved_at IS NULL");
                 ResultSet rows = q.executeQuery()) {
                rows.next();
                return rows.getLong(1);
            }
        });
    }

    public record Range(String topic, int partition, long from, long until) {}

    public Range range(String topic, int partition, long earliest, long end) throws SQLException {
        if (!Topics.RAW.equals(topic) && !Topics.SIGNALS.equals(topic) && !Topics.GRAPH_SIGNALS.equals(topic)) {
            throw new IllegalArgumentException("Unexpected audit topic");
        }
        return store.write(c -> {
            try (PreparedStatement query = store.statement(c, """
                    SELECT COALESCE((SELECT MAX(a.until_offset) FROM bs_audit_range a
                        WHERE a.topic=p.topic AND a.partition_id=p.partition_id),p.start_offset),p.next_offset
                    FROM bs_partition_progress p WHERE p.topic=? AND p.partition_id=?
                    """, topic, partition); ResultSet rows = query.executeQuery()) {
                if (!rows.next()) {
                    throw new SQLException("Projection has no partition inventory");
                }
                long from = rows.getLong(1);
                long until = Math.min(end, rows.getLong(2));
                if (from < earliest || from > until) {
                    throw new SQLException("Unverifiable retained range");
                }
                return new Range(topic, partition, from, until);
            }
        });
    }

    public boolean verify(Range range, long next, List<Delivery> observed) throws SQLException {
        if (next <= range.from() || next > range.until()) {
            throw new IllegalArgumentException("Audit cursor outside frozen range");
        }
        boolean raw = Topics.RAW.equals(range.topic());
        long prior = range.from() - 1;
        for (Delivery item : observed) {
            if (item.offset() <= prior || item.offset() >= next || !(raw ? "ARCHIVED" : "OK").equals(item.outcome())) {
                return false;
            }
            prior = item.offset();
        }
        String payload = Json.write(observed);
        return store.write(c -> {
            try (PreparedStatement check = store.statement(c, raw ? """
                    WITH actual AS (
                        SELECT d.kafka_offset,d.payload,d.outcome,d.topic||':'||d.partition_id||':'||d.kafka_offset locator
                        FROM bs_delivery d
                        WHERE d.topic=? AND d.partition_id=? AND d.kafka_offset>=? AND d.kafka_offset<?
                    )
                    SELECT COUNT(*) FROM actual a FULL OUTER JOIN
                      JSON_TABLE(?, '$[*]' ERROR ON ERROR COLUMNS (
                          pos NUMBER PATH '$.offset', body CLOB PATH '$.payload'
                      )) j ON a.kafka_offset=j.pos
                    WHERE a.kafka_offset IS NULL OR j.pos IS NULL OR a.outcome<>'ARCHIVED'
                        OR a.payload IS NULL OR DBMS_LOB.COMPARE(a.payload,j.body)<>0
                        OR 1<>(SELECT COUNT(*) FROM bs_delivery r WHERE r.topic='transactions.decisions.v1'
                              AND r.entity_id=a.locator AND r.outcome<>'INVALID_WIRE_RECORD')
                    """ : """
                    WITH actual AS (
                        SELECT d.kafka_offset,d.payload,d.outcome,d.entity_id,d.revision,
                            r.payload stored_payload,s.revision current_rev
                        FROM bs_delivery d
                        LEFT JOIN bs_signal_revision r ON r.signal_id=d.entity_id AND r.revision=d.revision
                        LEFT JOIN bs_signal_current s ON s.signal_id=d.entity_id
                        WHERE d.topic=? AND d.partition_id=? AND d.kafka_offset>=? AND d.kafka_offset<?
                    )
                    SELECT COUNT(*) FROM actual a FULL OUTER JOIN
                      JSON_TABLE(?, '$[*]' ERROR ON ERROR COLUMNS (
                          pos NUMBER PATH '$.offset', id VARCHAR2(256 CHAR) PATH '$.id',
                          rev NUMBER PATH '$.revision', body CLOB PATH '$.payload'
                      )) j ON a.kafka_offset=j.pos
                    WHERE a.kafka_offset IS NULL OR j.pos IS NULL OR a.outcome<>'OK'
                        OR a.stored_payload IS NULL OR a.current_rev IS NULL OR a.current_rev<j.rev
                        OR a.entity_id<>j.id OR a.revision<>j.rev
                        OR NOT JSON_EQUAL(a.payload,j.body ERROR ON ERROR)
                        OR NOT JSON_EQUAL(a.stored_payload,j.body ERROR ON ERROR)
                    """, range.topic(), range.partition(), range.from(), next)) {
                check.setCharacterStream(5, new StringReader(payload), payload.length());
                try (ResultSet row = check.executeQuery()) {
                    row.next();
                    if (row.getLong(1) != 0) {
                        return false;
                    }
                }
            }
            return store.update(c, """
                    INSERT INTO bs_audit_range(topic,partition_id,from_offset,until_offset,verified_count)
                    SELECT p.topic,p.partition_id,?,?,? FROM bs_partition_progress p
                    WHERE p.topic=? AND p.partition_id=? AND p.next_offset>=?
                      AND COALESCE((SELECT MAX(a.until_offset) FROM bs_audit_range a
                        WHERE a.topic=p.topic AND a.partition_id=p.partition_id),p.start_offset)=?
                    """, range.from(), next, observed.size(), range.topic(), range.partition(), next, range.from()) == 1;
        });
    }
}
