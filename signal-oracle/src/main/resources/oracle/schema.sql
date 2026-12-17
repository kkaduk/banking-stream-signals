-- Oracle AI Database 26ai. Run once as the application schema owner.

CREATE TABLE bs_transaction (
    transaction_id VARCHAR2(160 CHAR) PRIMARY KEY,
    revision NUMBER(19) NOT NULL,
    event_time_ms NUMBER(19) NOT NULL,
    payload CLOB NOT NULL CHECK (payload IS JSON)
);

CREATE TABLE bs_vertex (
    entity_id VARCHAR2(160 CHAR) PRIMARY KEY
);

CREATE TABLE bs_graph_edge (
    edge_id VARCHAR2(256 CHAR) PRIMARY KEY,
    transaction_id VARCHAR2(160 CHAR) NOT NULL,
    revision NUMBER(19) NOT NULL,
    event_time_ms NUMBER(19) NOT NULL,
    source_id VARCHAR2(160 CHAR) NOT NULL REFERENCES bs_vertex(entity_id),
    target_id VARCHAR2(160 CHAR) NOT NULL REFERENCES bs_vertex(entity_id),
    relationship VARCHAR2(80 CHAR) NOT NULL,
    active NUMBER(1) NOT NULL CHECK (active IN (0, 1))
);

CREATE INDEX bs_graph_edge_src_ix ON bs_graph_edge (source_id, active, event_time_ms DESC, edge_id);
CREATE INDEX bs_graph_edge_dst_ix ON bs_graph_edge (target_id, active, event_time_ms DESC, edge_id);

CREATE PROPERTY GRAPH bs_transaction_graph
    VERTEX TABLES (
        bs_vertex KEY (entity_id)
        LABEL graph_entity PROPERTIES (entity_id)
    )
    EDGE TABLES (
        bs_graph_edge KEY (edge_id)
        SOURCE KEY (source_id) REFERENCES bs_vertex (entity_id)
        DESTINATION KEY (target_id) REFERENCES bs_vertex (entity_id)
        LABEL graph_observation
        PROPERTIES (edge_id, transaction_id, revision, event_time_ms, source_id, target_id, relationship, active)
    );

CREATE TABLE bs_signal_revision (
    signal_id VARCHAR2(256 CHAR) NOT NULL,
    revision NUMBER(19) NOT NULL,
    payload CLOB NOT NULL CHECK (payload IS JSON),
    received_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    PRIMARY KEY (signal_id, revision)
);

CREATE TABLE bs_signal_current (
    signal_id VARCHAR2(256 CHAR) PRIMARY KEY,
    revision NUMBER(19) NOT NULL,
    event_time_ms NUMBER(19) NOT NULL,
    algorithm VARCHAR2(100 CHAR) NOT NULL,
    subject_id VARCHAR2(160 CHAR) NOT NULL,
    feature_scope VARCHAR2(160 CHAR),
    active NUMBER(1) NOT NULL CHECK (active IN (0, 1)),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    work_revision NUMBER(19),
    pending_algorithm GENERATED ALWAYS AS (
        CASE WHEN work_revision IS NULL OR work_revision < revision THEN algorithm END
    ) VIRTUAL,
    pending_updated_at GENERATED ALWAYS AS (
        CASE WHEN work_revision IS NULL OR work_revision < revision THEN updated_at END
    ) VIRTUAL,
    FOREIGN KEY (signal_id, revision) REFERENCES bs_signal_revision(signal_id, revision)
);

CREATE INDEX bs_signal_subject_ix ON bs_signal_current (subject_id, event_time_ms DESC, signal_id);
-- Completed revisions have a null pending algorithm and are omitted from this B-tree.
-- Oracle wraps time-zone timestamp index keys in a function, which cannot reference a virtual column.
CREATE INDEX bs_signal_pending_alg_ix ON bs_signal_current (pending_algorithm);

CREATE TABLE bs_graph_outbox (
    seed_id VARCHAR2(256 CHAR) NOT NULL,
    active NUMBER(1) NOT NULL CHECK (active IN (0, 1)),
    signal_id VARCHAR2(256 CHAR) NOT NULL,
    revision NUMBER(19) NOT NULL,
    sequence_no NUMBER GENERATED ALWAYS AS IDENTITY,
    payload CLOB NOT NULL CHECK (payload IS JSON),
    published_at TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (signal_id, revision)
);

CREATE INDEX bs_graph_outbox_seed_ix ON bs_graph_outbox (seed_id, revision, active);
CREATE INDEX bs_graph_outbox_work_ix ON bs_graph_outbox (published_at, sequence_no);

CREATE TABLE bs_graph_embedding (
    subject_id VARCHAR2(160 CHAR) PRIMARY KEY,
    event_time_ms NUMBER(19) NOT NULL,
    embedding VECTOR(32, FLOAT32) NOT NULL
);
