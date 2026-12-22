-- Apply after schema.sql, including on an existing v1 schema. One source cluster per schema.
CREATE TABLE IF NOT EXISTS bs_source_topic (
    topic VARCHAR2(100 CHAR) PRIMARY KEY,
    cluster_id VARCHAR2(128 CHAR) NOT NULL,
    topic_id VARCHAR2(128 CHAR) NOT NULL,
    first_seen_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS bs_partition_progress (
    topic VARCHAR2(100 CHAR) NOT NULL,
    partition_id NUMBER(10) NOT NULL,
    start_offset NUMBER(19) NOT NULL,
    next_offset NUMBER(19) NOT NULL,
    fence NUMBER(19) NOT NULL,
    advanced_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    PRIMARY KEY (topic, partition_id),
    CHECK (next_offset >= start_offset AND start_offset >= 0)
);

-- A physical delivery is independent of the logical revision key.
CREATE TABLE IF NOT EXISTS bs_delivery (
    topic VARCHAR2(100 CHAR) NOT NULL,
    partition_id NUMBER(10) NOT NULL,
    kafka_offset NUMBER(19) NOT NULL,
    kafka_time_ms NUMBER(19) NOT NULL,
    received_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    batch_id VARCHAR2(36 CHAR) NOT NULL,
    entity_id VARCHAR2(256 CHAR),
    revision NUMBER(19),
    event_time_ms NUMBER(19),
    outcome VARCHAR2(40 CHAR) NOT NULL,
    payload CLOB,
    PRIMARY KEY (topic, partition_id, kafka_offset)
);
CREATE INDEX IF NOT EXISTS bs_delivery_batch_ix ON bs_delivery(batch_id);
CREATE INDEX IF NOT EXISTS bs_delivery_key_ix ON bs_delivery(topic, entity_id, revision);

CREATE TABLE IF NOT EXISTS bs_repair (
    topic VARCHAR2(100 CHAR) NOT NULL,
    partition_id NUMBER(10) NOT NULL,
    kafka_offset NUMBER(19) NOT NULL,
    reason VARCHAR2(40 CHAR) NOT NULL,
    opened_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    notified_at TIMESTAMP WITH TIME ZONE,
    resolved_at TIMESTAMP WITH TIME ZONE,
    resolution VARCHAR2(512 CHAR),
    PRIMARY KEY (topic, partition_id, kafka_offset),
    FOREIGN KEY (topic, partition_id, kafka_offset) REFERENCES bs_delivery,
    CHECK (resolved_at IS NULL OR resolution IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS bs_repair_open_ix ON bs_repair(resolved_at, topic, opened_at);

CREATE TABLE IF NOT EXISTS bs_work_lease (
    work_kind VARCHAR2(10 CHAR) NOT NULL,
    signal_id VARCHAR2(256 CHAR) NOT NULL,
    revision NUMBER(19) NOT NULL,
    worker_id VARCHAR2(64 CHAR) NOT NULL,
    token NUMBER(19) NOT NULL,
    attempts NUMBER(10) NOT NULL,
    expires_at TIMESTAMP WITH TIME ZONE NOT NULL,
    PRIMARY KEY (work_kind, signal_id, revision)
);
CREATE SEQUENCE IF NOT EXISTS bs_work_token CACHE 1000;

CREATE TABLE IF NOT EXISTS bs_graph_assessment (
    seed_id VARCHAR2(256 CHAR) NOT NULL,
    revision NUMBER(19) NOT NULL,
    assessed_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    edge_barrier CLOB NOT NULL CHECK (edge_barrier IS JSON),
    result_count NUMBER(10) NOT NULL,
    PRIMARY KEY (seed_id, revision)
);

CREATE TABLE IF NOT EXISTS bs_audit_range (
    topic VARCHAR2(100 CHAR) NOT NULL,
    partition_id NUMBER(10) NOT NULL,
    from_offset NUMBER(19) NOT NULL,
    until_offset NUMBER(19) NOT NULL,
    verified_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    verified_count NUMBER(19) NOT NULL,
    PRIMARY KEY (topic, partition_id, from_offset),
    CHECK (from_offset < until_offset)
);

CREATE INDEX IF NOT EXISTS bs_audit_until_ix ON bs_audit_range(topic, partition_id, until_offset);

CREATE OR REPLACE VIEW bs_open_repair_v AS
SELECT r.topic, r.partition_id, r.kafka_offset, r.reason, r.opened_at, r.notified_at,
       d.entity_id, d.revision, d.event_time_ms, d.payload
FROM bs_repair r JOIN bs_delivery d ON d.topic=r.topic AND d.partition_id=r.partition_id
    AND d.kafka_offset=r.kafka_offset WHERE r.resolved_at IS NULL;

-- Grants belong to this institution's schema. Each evidence operation requires a separate grant.
CREATE TABLE IF NOT EXISTS bs_access_grant (
    client_sha256 VARCHAR2(64 BYTE) NOT NULL,
    purpose VARCHAR2(40 BYTE) NOT NULL,
    operation VARCHAR2(32 BYTE) NOT NULL,
    resource_id VARCHAR2(256 CHAR) NOT NULL,
    valid_from TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    valid_to TIMESTAMP WITH TIME ZONE NOT NULL,
    PRIMARY KEY (client_sha256, purpose, operation, resource_id),
    CHECK (valid_to > valid_from)
);

CREATE TABLE IF NOT EXISTS bs_access_audit (
    request_no NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    requested_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    client_sha256 VARCHAR2(64 BYTE),
    purpose VARCHAR2(40 BYTE),
    operation VARCHAR2(32 BYTE) NOT NULL,
    resource_id VARCHAR2(256 CHAR),
    allowed NUMBER(1) NOT NULL CHECK (allowed IN (0,1))
);
