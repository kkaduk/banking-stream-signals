-- Oracle 26ai. Bind :expected_signals to a JSON array from a bounded read_committed
-- export of signals.online.v1 and signals.graph.v1. See docs/architecture/enterprise.md.
-- The caller owns offsets, pagination and the verification deadline. Read-only.
-- Compare the immutable revision, including withdrawals, never the latest feature.
WITH expected AS (
    SELECT j.*
    FROM JSON_TABLE(:expected_signals, '$[*]' ERROR ON ERROR COLUMNS (
        src_topic VARCHAR2(100 CHAR) PATH '$.topic' ERROR ON EMPTY,
        src_partition NUMBER PATH '$.partition' ERROR ON EMPTY,
        src_offset NUMBER PATH '$.offset' ERROR ON EMPTY,
        signal_id VARCHAR2(256 CHAR) PATH '$.value.signalId' ERROR ON EMPTY,
        revision NUMBER PATH '$.value.revision' ERROR ON EMPTY,
        expected_payload CLOB FORMAT JSON PATH '$.value' ERROR ON EMPTY
    )) j
), checked AS (
    SELECT e.src_topic, e.src_partition, e.src_offset, e.signal_id, e.revision,
        CASE
            WHEN e.src_topic IS NULL OR e.src_topic NOT IN ('signals.online.v1','signals.graph.v1')
              OR e.src_partition IS NULL OR e.src_offset IS NULL OR e.signal_id IS NULL OR e.revision IS NULL
              OR e.src_partition < 0 OR e.src_offset < 0 OR e.revision < 0 THEN 'INVALID_MANIFEST'
            WHEN r.signal_id IS NULL THEN 'MISSING_REVISION'
            WHEN NOT JSON_EQUAL(e.expected_payload, r.payload ERROR ON ERROR) THEN 'PAYLOAD_CONFLICT'
            WHEN c.signal_id IS NULL OR c.revision < e.revision THEN 'CURRENT_BEHIND'
            ELSE 'MATCHED'
        END AS outcome
    FROM expected e
    LEFT JOIN bs_signal_revision r ON r.signal_id=e.signal_id AND r.revision=e.revision
    LEFT JOIN bs_signal_current c ON c.signal_id=e.signal_id
)
SELECT src_topic, src_partition, src_offset, signal_id, revision, outcome
FROM checked ORDER BY src_topic, src_partition, src_offset;
