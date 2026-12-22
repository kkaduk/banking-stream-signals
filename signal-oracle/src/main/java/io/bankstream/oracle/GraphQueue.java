package io.bankstream.oracle;

import io.bankstream.contracts.Json;
import io.bankstream.contracts.Signal;
import io.bankstream.contracts.Topics;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Short claim transactions. A database sequence fences delayed workers after lease expiry. */
public final class GraphQueue {
    private final String worker = UUID.randomUUID().toString();
    private final OracleSignalStore store;
    private final long leaseMillis;

    public GraphQueue(OracleSignalStore store, long leaseMillis) {
        if (leaseMillis <= 0) {
            throw new IllegalArgumentException("Positive lease duration required");
        }
        this.store = store;
        this.leaseMillis = leaseMillis;
    }

    public record Claim(Signal signal, long token) {}

    /** All unprocessed revisions for a seed family, including leases and the settle delay. */
    public long pendingSeeds(String algorithm) throws SQLException {
        return store.write(c -> {
            try (PreparedStatement query = store.statement(c, """
                    SELECT COUNT(*) FROM bs_signal_current
                    WHERE pending_algorithm=? AND signal_id NOT LIKE 'GRAPH:%'
                    """, algorithm); ResultSet rows = query.executeQuery()) {
                rows.next();
                return rows.getLong(1);
            }
        });
    }

    public List<Claim> seeds(String algorithm, long delay, int limit) throws SQLException {
        return claim("SEED", limit, """
                SELECT r.payload FROM bs_signal_current s JOIN bs_signal_revision r
                  ON r.signal_id=s.signal_id AND r.revision=s.revision
                WHERE s.pending_algorithm=? AND s.signal_id NOT LIKE 'GRAPH:%'
                  AND s.pending_updated_at <= SYSTIMESTAMP-NUMTODSINTERVAL(?/1000,'SECOND')
                  AND NOT EXISTS (SELECT 1 FROM bs_work_lease l WHERE l.work_kind='SEED'
                    AND l.signal_id=s.signal_id AND l.revision=s.revision AND l.expires_at>SYSTIMESTAMP)
                ORDER BY s.pending_updated_at,s.signal_id FOR UPDATE OF s.work_revision SKIP LOCKED
                """, algorithm, delay);
    }

    public List<Claim> outbox(int limit) throws SQLException {
        return claim("OUTBOX", limit, """
                SELECT o.payload FROM bs_graph_outbox o
                WHERE o.published_at IS NULL
                  AND NOT EXISTS (SELECT 1 FROM bs_graph_outbox prior_row WHERE prior_row.signal_id=o.signal_id
                    AND prior_row.revision<o.revision AND prior_row.published_at IS NULL)
                  AND NOT EXISTS (SELECT 1 FROM bs_work_lease l WHERE l.work_kind='OUTBOX'
                    AND l.signal_id=o.signal_id AND l.revision=o.revision AND l.expires_at>SYSTIMESTAMP)
                ORDER BY o.sequence_no FOR UPDATE OF o.published_at SKIP LOCKED
                """);
    }

    private List<Claim> claim(String kind, int limit, String sql, Object... args) throws SQLException {
        if (limit < 1 || limit > 1000) {
            throw new IllegalArgumentException("Invalid graph claim size");
        }
        return store.write(c -> {
            List<Claim> claims = new ArrayList<>();
            try (PreparedStatement query = store.statement(c, sql, args)) {
                query.setFetchSize(limit);
                try (ResultSet rows = query.executeQuery()) {
                    long token = 0;
                    while (claims.size() < limit && rows.next()) {
                        Signal signal = Json.read(rows.getString(1), Signal.class);
                        if (claims.isEmpty()) {
                            try (PreparedStatement seq = store.statement(c, "SELECT bs_work_token.NEXTVAL FROM dual");
                                 ResultSet tokenRow = seq.executeQuery()) {
                                tokenRow.next();
                                token = tokenRow.getLong(1);
                            }
                        }
                        if (store.update(c, """
                                MERGE INTO bs_work_lease l USING (
                                  SELECT ? kind,? sid,? rev,? worker,? token,
                                    SYSTIMESTAMP+NUMTODSINTERVAL(?/1000,'SECOND') deadline FROM dual
                                ) i ON (l.work_kind=i.kind AND l.signal_id=i.sid AND l.revision=i.rev)
                                WHEN MATCHED THEN UPDATE SET l.worker_id=i.worker,l.token=i.token,
                                  l.attempts=l.attempts+1,l.expires_at=i.deadline WHERE l.expires_at<=SYSTIMESTAMP
                                WHEN NOT MATCHED THEN INSERT(work_kind,signal_id,revision,worker_id,token,attempts,expires_at)
                                  VALUES(i.kind,i.sid,i.rev,i.worker,i.token,1,i.deadline)
                                """, kind, signal.signalId(), signal.revision(), worker, token, leaseMillis) == 1) {
                            claims.add(new Claim(signal, token));
                        }
                    }
                }
            }
            return claims;
        });
    }

    /** Compare a frozen end-offset vector, never a moving target during catch-up. */
    public boolean covers(Map<Integer, Long> barrier) throws SQLException {
        if (barrier.isEmpty()) {
            return false;
        }
        return store.write(c -> {
            int matched = 0;
            try (PreparedStatement q = store.statement(c, """
                    SELECT p.partition_id,p.next_offset FROM bs_partition_progress p WHERE p.topic=?
                    AND NOT EXISTS (SELECT 1 FROM bs_repair r WHERE r.topic=p.topic
                        AND r.partition_id=p.partition_id AND r.resolved_at IS NULL)
                    """, Topics.EDGES); ResultSet rows = q.executeQuery()) {
                while (rows.next()) {
                    Long required = barrier.get(rows.getInt(1));
                    if (required != null && rows.getLong(2) >= required) {
                        matched++;
                    }
                }
            }
            return matched == barrier.size();
        });
    }

    private boolean consume(Connection c, String kind, Claim claim) throws SQLException {
        return store.update(c, """
                DELETE FROM bs_work_lease WHERE work_kind=? AND signal_id=? AND revision=?
                    AND worker_id=? AND token=? AND expires_at>SYSTIMESTAMP
                """, kind, claim.signal().signalId(), claim.signal().revision(), worker, claim.token()) == 1;
    }

    public boolean stage(Claim claim, OracleGraphAnalytics.Analysis analysis, Map<Integer, Long> barrier)
            throws SQLException {
        return store.write(c -> {
            Signal seed = claim.signal();
            try (PreparedStatement lock = store.statement(c, """
                    SELECT revision FROM bs_signal_current WHERE signal_id=? FOR UPDATE
                    """, seed.signalId()); ResultSet row = lock.executeQuery()) {
                if (!row.next() || !consume(c, "SEED", claim) || row.getLong(1) != seed.revision()) {
                    return false;
                }
            }
            if (!store.stageSeedOutputs(c, seed, analysis.signals())) {
                return false;
            }
            if (analysis.embedding() != null) {
                store.storeEmbedding(c, seed.subjectId(), seed.eventTime(), analysis.embedding());
            }
            store.update(c, """
                    INSERT INTO bs_graph_assessment(seed_id,revision,edge_barrier,result_count) VALUES(?,?,?,?)
                    """, seed.signalId(), seed.revision(), Json.write(barrier), analysis.signals().size());
            return true;
        });
    }

    public boolean published(Claim claim) throws SQLException {
        return store.write(c -> {
            try (PreparedStatement lock = store.statement(c, """
                    SELECT published_at FROM bs_graph_outbox WHERE signal_id=? AND revision=? FOR UPDATE
                    """, claim.signal().signalId(), claim.signal().revision()); ResultSet row = lock.executeQuery()) {
                if (!row.next() || !consume(c, "OUTBOX", claim)) {
                    return false;
                }
            }
            return store.update(c, """
                    UPDATE bs_graph_outbox SET published_at=SYSTIMESTAMP
                    WHERE signal_id=? AND revision=? AND published_at IS NULL
                    """, claim.signal().signalId(), claim.signal().revision()) == 1;
        });
    }
}
