package io.bankstream.oracle;

import io.bankstream.contracts.GraphEdge;
import io.bankstream.contracts.Json;
import io.bankstream.contracts.Signal;
import io.bankstream.contracts.TransactionEvent;
import io.bankstream.oracle.GraphSample.Neighbor;

import javax.sql.DataSource;
import java.io.StringReader;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

public final class OracleSignalStore {
    private static final String UPSERT_TRANSACTION = """
            MERGE INTO bs_transaction t
            USING (SELECT ? transaction_id, ? revision, ? event_time_ms FROM dual) i
            ON (t.transaction_id = i.transaction_id)
            WHEN MATCHED THEN UPDATE SET t.revision = i.revision, t.event_time_ms = i.event_time_ms, t.payload = ?
              WHERE t.revision < i.revision
            WHEN NOT MATCHED THEN INSERT (transaction_id, revision, event_time_ms, payload)
              VALUES (i.transaction_id, i.revision, i.event_time_ms, ?)
            """;
    private static final String UPSERT_VERTEX = """
            MERGE INTO bs_vertex t USING (SELECT ? entity_id FROM dual) i ON (t.entity_id = i.entity_id)
            WHEN NOT MATCHED THEN INSERT (entity_id) VALUES (i.entity_id)
            """;
    private static final String UPSERT_EDGE = """
            MERGE INTO bs_graph_edge t USING (
              SELECT ? edge_id, ? transaction_id, ? revision, ? event_time_ms, ? source_id,
                     ? target_id, ? relationship, ? active FROM dual
            ) i ON (t.edge_id = i.edge_id)
            WHEN MATCHED THEN UPDATE SET t.transaction_id = i.transaction_id, t.revision = i.revision,
              t.event_time_ms = i.event_time_ms, t.source_id = i.source_id, t.target_id = i.target_id,
              t.relationship = i.relationship, t.active = i.active WHERE t.revision < i.revision
            WHEN NOT MATCHED THEN INSERT
              (edge_id, transaction_id, revision, event_time_ms, source_id, target_id, relationship, active)
              VALUES (i.edge_id, i.transaction_id, i.revision, i.event_time_ms, i.source_id,
                      i.target_id, i.relationship, i.active)
            """;
    private static final String UPSERT_SIGNAL = """
            MERGE INTO bs_signal_current t USING (
              SELECT ? signal_id, ? revision, ? event_time_ms, ? algorithm, ? subject_id, ? active, ? feature_scope
              FROM dual
            ) i ON (t.signal_id = i.signal_id)
            WHEN MATCHED THEN UPDATE SET t.revision = i.revision, t.event_time_ms = i.event_time_ms,
              t.algorithm = i.algorithm, t.subject_id = i.subject_id, t.active = i.active,
              t.feature_scope = i.feature_scope, t.updated_at = SYSTIMESTAMP WHERE t.revision < i.revision
            WHEN NOT MATCHED THEN INSERT
              (signal_id, revision, event_time_ms, algorithm, subject_id, active, feature_scope)
              VALUES (i.signal_id, i.revision, i.event_time_ms, i.algorithm, i.subject_id, i.active, i.feature_scope)
            """;
    private static final String CURRENT_JOIN = """
              FROM bs_signal_current s JOIN bs_signal_revision r
                ON r.signal_id = s.signal_id AND r.revision = s.revision
            """;
    private static final String NEIGHBORHOOD = """
            SELECT origin_id, neighbor_id, edge_id, transaction_id, revision, event_time_ms, source_id, target_id,
                   relationship, active
            FROM (
              SELECT g.*, ROW_NUMBER() OVER (PARTITION BY origin_id ORDER BY event_time_ms DESC, edge_id) rn
              FROM GRAPH_TABLE (bs_transaction_graph
                MATCH (a IS graph_entity)-[e IS graph_observation]-(b IS graph_entity)
                WHERE a.entity_id IN (%s) AND e.active = 1 AND e.event_time_ms >= ? AND e.event_time_ms <= ?
                  AND (e.relationship <> 'TRANSFER' OR e.source_id = a.entity_id)
                COLUMNS (
                  a.entity_id AS origin_id, b.entity_id AS neighbor_id, e.edge_id AS edge_id,
                  e.transaction_id AS transaction_id, e.revision AS revision, e.event_time_ms AS event_time_ms,
                  e.source_id AS source_id, e.target_id AS target_id, e.relationship AS relationship, e.active AS active
                )
              ) g
            ) WHERE rn <= ?
            ORDER BY origin_id, rn
            """;

    private final DataSource dataSource;
    private final int queryTimeoutSeconds;

    public OracleSignalStore(DataSource dataSource) {
        this(dataSource, 5);
    }

    public OracleSignalStore(DataSource dataSource, int queryTimeoutSeconds) {
        this.dataSource = Objects.requireNonNull(dataSource);
        if (queryTimeoutSeconds < 1) {
            throw new IllegalArgumentException("The JDBC query timeout must be positive");
        }
        this.queryTimeoutSeconds = queryTimeoutSeconds;
    }

    public boolean recordTransaction(TransactionEvent event) throws SQLException {
        return recordTransactions(List.of(event)) > 0;
    }

    public int recordTransactions(List<TransactionEvent> events) throws SQLException {
        return write(connection -> {
            int changes = 0;
            for (TransactionEvent event : events) {
                Document document = document(event);
                changes += update(connection, UPSERT_TRANSACTION, event.transactionId(), event.revision(),
                        event.eventTime(), document, document);
            }
            return changes;
        });
    }

    public boolean recordEdge(GraphEdge edge) throws SQLException {
        return recordEdges(List.of(edge)) > 0;
    }

    public int recordEdges(List<GraphEdge> edges) throws SQLException {
        return write(connection -> {
            int changes = 0;
            for (GraphEdge edge : edges) {
                // Use a single lock order for vertices even when two transfers have opposite directions.
                if (edge.sourceId().compareTo(edge.targetId()) < 0) {
                    update(connection, UPSERT_VERTEX, edge.sourceId());
                    update(connection, UPSERT_VERTEX, edge.targetId());
                } else {
                    update(connection, UPSERT_VERTEX, edge.targetId());
                    update(connection, UPSERT_VERTEX, edge.sourceId());
                }
                changes += update(connection, UPSERT_EDGE, edge.edgeId(), edge.transactionId(), edge.revision(),
                        edge.eventTime(), edge.sourceId(), edge.targetId(), edge.relationship(), flag(edge.active()));
            }
            return changes;
        });
    }

    public boolean recordSignal(Signal signal) throws SQLException {
        return recordSignals(List.of(signal)) > 0;
    }

    public int recordSignals(List<Signal> signals) throws SQLException {
        return write(connection -> {
            int changes = 0;
            for (Signal signal : signals) {
                if (insertRevision(connection, signal)) {
                    changes += update(connection, UPSERT_SIGNAL, signal.signalId(), signal.revision(),
                            signal.eventTime(), signal.algorithm(), signal.subjectId(), flag(signal.active()), signal.scope());
                }
            }
            return changes;
        });
    }

    private boolean insertRevision(Connection connection, Signal signal) throws SQLException {
        try {
            update(connection, """
                    INSERT INTO bs_signal_revision (signal_id, revision, payload) VALUES (?, ?, ?)
                    """, signal.signalId(), signal.revision(), document(signal));
            return true;
        } catch (SQLException failure) {
            if (failure.getErrorCode() == 1) {
                try (PreparedStatement read = statement(connection, """
                        SELECT payload FROM bs_signal_revision WHERE signal_id=? AND revision=?
                        """, signal.signalId(), signal.revision()); ResultSet row = read.executeQuery()) {
                    if (row.next() && Json.read(row.getString(1), Signal.class).equals(signal)) {
                        return false;
                    }
                    throw new SQLException("Conflicting immutable signal revision", failure);
                }
            }
            throw failure;
        }
    }

    public Optional<Signal> findSignal(String signalId) throws SQLException {
        return signals("SELECT r.payload " + CURRENT_JOIN + " WHERE s.signal_id = ?", signalId)
                .stream().findFirst();
    }

    public List<Signal> findSignals(String subjectId, int limit) throws SQLException {
        return signals("SELECT r.payload " + CURRENT_JOIN + """
                WHERE s.subject_id = ? ORDER BY s.event_time_ms DESC, s.revision DESC, s.signal_id
                FETCH FIRST ? ROWS ONLY
                """, subjectId, checkedLimit(limit));
    }

    /** Commit both approvals and denials before allowing a read. */
    public boolean authorize(String fingerprint, String purpose, String operation, String resource) throws SQLException {
        return write(c -> {
            boolean allowed;
            try (PreparedStatement query = statement(c, """
                    SELECT 1 FROM bs_access_grant WHERE client_sha256=? AND purpose=? AND operation=?
                    AND resource_id=? AND valid_from<=SYSTIMESTAMP AND valid_to>SYSTIMESTAMP
                    """, fingerprint, purpose, operation, resource); ResultSet rows = query.executeQuery()) {
                allowed = rows.next();
            }
            update(c, """
                    INSERT INTO bs_access_audit(client_sha256,purpose,operation,resource_id,allowed) VALUES(?,?,?,?,?)
                    """, fingerprint, purpose, operation, resource, flag(allowed));
            return allowed;
        });
    }

    public record CustomerProfile(String customerId, String status, long asOfMs, long accounts,
                                  long cards, long activeFeatures, Long latestSignalMs) {}

    public Optional<CustomerProfile> customerProfile(String id) throws SQLException {
        try (Connection c = dataSource.getConnection(); PreparedStatement query = statement(c, """
                SELECT customer_status,as_of_ms,account_count,card_count,feature_count,latest_signal_ms
                FROM bs_customer_profile_v WHERE customer_id=?
                """, id); ResultSet rows = query.executeQuery()) {
            return rows.next() ? Optional.of(new CustomerProfile(id, rows.getString(1), rows.getLong(2),
                    rows.getLong(3), rows.getLong(4), rows.getLong(5), rows.getObject(6, Long.class)))
                    : Optional.empty();
        }
    }

    public List<Signal> findFeatures(String subjectId, int limit) throws SQLException {
        return signals("""
                SELECT payload FROM (
                  SELECT r.payload, s.event_time_ms, s.signal_id, ROW_NUMBER() OVER (
                    PARTITION BY s.algorithm, s.feature_scope ORDER BY s.event_time_ms DESC, s.revision DESC, s.signal_id
                  ) rn
                """ + CURRENT_JOIN + """
                  WHERE s.subject_id = ? AND s.active = 1
                ) WHERE rn = 1 ORDER BY event_time_ms DESC, signal_id FETCH FIRST ? ROWS ONLY
                """, subjectId, checkedLimit(limit));
    }

    boolean stageSeedOutputs(Connection connection, Signal seed, List<Signal> outputs) throws SQLException {
        Long previousRevision;
        try (PreparedStatement query = statement(connection, """
                SELECT revision, work_revision FROM bs_signal_current WHERE signal_id = ? FOR UPDATE
                """, seed.signalId()); ResultSet row = query.executeQuery()) {
            if (!row.next() || row.getLong(1) != seed.revision()) {
                return false;
            }
            long assessedRevision = row.getLong(2);
            previousRevision = row.wasNull() ? null : assessedRevision;
            if (previousRevision != null && previousRevision >= seed.revision()) {
                return false;
            }
        }

        Map<String, Signal> changes = new LinkedHashMap<>();
        for (Signal output : outputs) {
            if (output.revision() != seed.revision() || changes.putIfAbsent(output.signalId(), output) != null) {
                throw new IllegalArgumentException("Graph results must have unique identities and the seed revision");
            }
        }
        if (previousRevision != null) {
            retractMissing(connection, seed, previousRevision, changes);
        }
        for (Signal output : changes.values()) {
            update(connection, """
                    INSERT INTO bs_graph_outbox (seed_id, active, signal_id, revision, payload)
                      VALUES (?, ?, ?, ?, ?)
                    """, seed.signalId(), flag(output.active()), output.signalId(), output.revision(),
                    document(output));
        }
        update(connection, "UPDATE bs_signal_current SET work_revision = ? WHERE signal_id = ?",
                seed.revision(), seed.signalId());
        return true;

    }

    private void retractMissing(Connection connection, Signal seed, long previousRevision,
                                Map<String, Signal> changes) throws SQLException {
        try (PreparedStatement query = statement(connection, """
                SELECT signal_id, payload FROM bs_graph_outbox WHERE seed_id = ? AND revision = ? AND active = 1
                """, seed.signalId(), previousRevision); ResultSet rows = query.executeQuery()) {
            while (rows.next()) {
                if (!changes.containsKey(rows.getString(1))) {
                    Signal previous = Json.read(rows.getString(2), Signal.class);
                    changes.put(previous.signalId(), new Signal(previous.signalId(), previous.algorithm(),
                            previous.subjectId(), previous.transactionId(), seed.eventTime(), seed.revision(), false,
                            Map.of(), previous.evidence(), previous.truncated() || seed.truncated(), previous.scope()));
                }
            }
        }
    }

    public List<GraphEdge> neighborhood(String subjectId, long fromMs, long asOfMs, int limit) throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            return neighborhood(connection, List.of(subjectId), fromMs, asOfMs, checkedLimit(limit))
                    .stream().map(Neighbor::edge).distinct().toList();
        }
    }

    GraphSample sample(String seed, long fromMs, long asOfMs, GraphBounds bounds) throws SQLException {
        return write(connection -> {
            update(connection, "SET TRANSACTION READ ONLY");
            return GraphSample.explore(seed, bounds, frontier ->
                    neighborhood(connection, frontier, fromMs, asOfMs, bounds.maxNeighbors() + 1));
        });
    }

    private List<Neighbor> neighborhood(Connection connection, List<String> entities, long fromMs, long asOfMs,
                                        int limit) throws SQLException {
        List<Object> arguments = new ArrayList<>(entities);
        arguments.add(fromMs);
        arguments.add(asOfMs);
        arguments.add(limit);
        String placeholders = String.join(", ", Collections.nCopies(entities.size(), "?"));
        List<Neighbor> results = new ArrayList<>();
        try (PreparedStatement query = statement(connection, NEIGHBORHOOD.formatted(placeholders), arguments.toArray());
             ResultSet rows = query.executeQuery()) {
            while (rows.next()) {
                GraphEdge edge = new GraphEdge(rows.getString("edge_id"), rows.getString("transaction_id"),
                        rows.getLong("revision"), rows.getLong("event_time_ms"), rows.getString("source_id"),
                        rows.getString("target_id"), rows.getString("relationship"), rows.getInt("active") != 0);
                results.add(new Neighbor(rows.getString("origin_id"), rows.getString("neighbor_id"), edge));
            }
        }
        return results;
    }

    void storeEmbedding(Connection connection, String subject, long asOfMs, float[] vector) throws SQLException {
        String embedding = Json.write(vector);
        update(connection, """
                MERGE INTO bs_graph_embedding t USING (SELECT ? subject_id, ? event_time_ms FROM dual) i
                ON (t.subject_id = i.subject_id)
                WHEN MATCHED THEN UPDATE SET t.event_time_ms = i.event_time_ms,
                  t.embedding = TO_VECTOR(?, 32, FLOAT32) WHERE t.event_time_ms < i.event_time_ms
                WHEN NOT MATCHED THEN INSERT (subject_id, event_time_ms, embedding)
                  VALUES (i.subject_id, i.event_time_ms, TO_VECTOR(?, 32, FLOAT32))
                """, subject, asOfMs, embedding, embedding);
    }

    Optional<SimilarEntity> compare(String subject, long asOfMs, float[] vector) throws SQLException {
        return write(connection -> {
            String embedding = Json.write(vector);
            try (PreparedStatement query = statement(connection, """
                    SELECT subject_id, VECTOR_DISTANCE(embedding, TO_VECTOR(?, 32, FLOAT32), COSINE) distance
                    FROM bs_graph_embedding WHERE subject_id <> ? AND event_time_ms <= ?
                    ORDER BY VECTOR_DISTANCE(embedding, TO_VECTOR(?, 32, FLOAT32), COSINE)
                    FETCH APPROX FIRST 1 ROWS ONLY WITH TARGET ACCURACY 90
                    """, embedding, subject, asOfMs, embedding); ResultSet rows = query.executeQuery()) {
                if (rows.next()) {
                    double distance = rows.getDouble(2);
                    // Cosine distance is undefined for a zero vector in legacy data.
                    if (!rows.wasNull() && Double.isFinite(distance)) {
                        return Optional.of(new SimilarEntity(rows.getString(1), distance));
                    }
                }
                return Optional.empty();
            }
        });
    }

    record SimilarEntity(String subject, double distance) {
    }

    private List<Signal> signals(String sql, Object... args) throws SQLException {
        List<Signal> result = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement query = statement(connection, sql, args);
             ResultSet rows = query.executeQuery()) {
            while (rows.next()) {
                result.add(Json.read(rows.getString(1), Signal.class));
            }
        }
        return List.copyOf(result);
    }

    PreparedStatement statement(Connection connection, String sql, Object... args) throws SQLException {
        PreparedStatement statement = connection.prepareStatement(sql);
        try {
            statement.setQueryTimeout(queryTimeoutSeconds);
            for (int index = 0; index < args.length; index++) {
                Object argument = args[index];
                if (argument instanceof Document document) {
                    statement.setCharacterStream(index + 1, new StringReader(document.json()),
                            document.json().length());
                } else if (argument == null) {
                    statement.setNull(index + 1, Types.VARCHAR);
                } else {
                    statement.setObject(index + 1, argument);
                }
            }
            return statement;
        } catch (SQLException | RuntimeException failure) {
            try {
                statement.close();
            } catch (SQLException closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
    }

    int update(Connection connection, String sql, Object... args) throws SQLException {
        try (PreparedStatement statement = statement(connection, sql, args)) {
            return statement.executeUpdate();
        }
    }

    <T> T write(SqlWork<T> work) throws SQLException {
        for (int attempt = 0; ; attempt++) {
            try (Connection connection = dataSource.getConnection()) {
                connection.setAutoCommit(false);
                try {
                    T result = work.run(connection);
                    connection.commit();
                    return result;
                } catch (SQLException | RuntimeException failure) {
                    try {
                        connection.rollback();
                    } catch (SQLException rollbackFailure) {
                        failure.addSuppressed(rollbackFailure);
                        throw failure;
                    }
                    // Concurrent Oracle MERGE inserts can race on the same unique key.
                    if (!(failure instanceof SQLException sql)
                            || (sql.getErrorCode() != 1 && sql.getErrorCode() != 60) || attempt >= 2) {
                        throw failure;
                    }
                }
            }
        }
    }

    private static int checkedLimit(int limit) {
        if (limit < 1 || limit > 1000) {
            throw new IllegalArgumentException("Limit must be between 1 and 1000");
        }
        return limit;
    }

    private static int flag(boolean value) {
        return value ? 1 : 0;
    }

    private static Document document(Object value) {
        return new Document(Json.write(value));
    }

    private record Document(String json) {
    }

    @FunctionalInterface
    interface SqlWork<T> {
        T run(Connection connection) throws SQLException;
    }
}
