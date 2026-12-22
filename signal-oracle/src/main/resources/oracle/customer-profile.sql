-- Oracle AI Database 26ai. Apply after schema.sql as the schema owner.
-- IDs must use the same source namespace as TransactionEvent. No PANs or names.
CREATE TABLE IF NOT EXISTS bs_customer (
    customer_id VARCHAR2(160 CHAR) PRIMARY KEY,
    customer_status VARCHAR2(16 CHAR) DEFAULT 'ACTIVE' NOT NULL
        CHECK (customer_status IN ('ACTIVE', 'RESTRICTED', 'CLOSED'))
);

-- A master record exists independently of traffic or the graph edge projection.
CREATE TABLE IF NOT EXISTS bs_instrument (
    subject_id VARCHAR2(160 CHAR) PRIMARY KEY,
    CONSTRAINT bs_instrument_type_ck CHECK (
        (SUBSTR(subject_id, 1, 8) = 'ACCOUNT:' AND LENGTH(subject_id) BETWEEN 9 AND 136)
        OR (SUBSTR(subject_id, 1, 5) = 'CARD:' AND LENGTH(subject_id) BETWEEN 6 AND 133)
    )
);

CREATE TABLE IF NOT EXISTS bs_customer_link (
    subject_id VARCHAR2(160 CHAR) NOT NULL REFERENCES bs_instrument(subject_id),
    customer_id VARCHAR2(160 CHAR) NOT NULL REFERENCES bs_customer(customer_id),
    relationship_role VARCHAR2(20 CHAR) NOT NULL,
    valid_from_ms NUMBER(19) NOT NULL,
    valid_to_ms NUMBER(19),
    source_ref VARCHAR2(160 CHAR) NOT NULL,
    CONSTRAINT bs_customer_link_pk PRIMARY KEY (subject_id, customer_id, valid_from_ms),
    CONSTRAINT bs_customer_period_ck CHECK (valid_from_ms >= 0 AND
        (valid_to_ms IS NULL OR valid_to_ms > valid_from_ms)),
    CONSTRAINT bs_customer_role_ck CHECK (
        (SUBSTR(subject_id, 1, 8) = 'ACCOUNT:' AND relationship_role IN ('OWNER','JOINT_OWNER','SIGNATORY'))
        OR (SUBSTR(subject_id, 1, 5) = 'CARD:' AND relationship_role IN ('HOLDER','ADDITIONAL_HOLDER'))
    )
);

CREATE INDEX IF NOT EXISTS bs_customer_links_ix
    ON bs_customer_link (customer_id, valid_from_ms, valid_to_ms, subject_id);

-- Serialize competing master-data writes per instrument, never per payment.
-- Check the final state of multi-row statements. Multiple customers may share a subject.
CREATE OR REPLACE TRIGGER bs_customer_link_guard
FOR INSERT OR UPDATE ON bs_customer_link
COMPOUND TRIGGER
    TYPE touched_set IS TABLE OF BOOLEAN INDEX BY VARCHAR2(640);
    touched touched_set;

    AFTER EACH ROW IS
    BEGIN
        touched(:NEW.subject_id) := TRUE;
    END AFTER EACH ROW;

    AFTER STATEMENT IS
        token VARCHAR2(160 CHAR);
        locked_id bs_instrument.subject_id%TYPE;
        conflicts NUMBER;
    BEGIN
        token := touched.FIRST;
        WHILE token IS NOT NULL LOOP
            SELECT subject_id INTO locked_id FROM bs_instrument WHERE subject_id = token FOR UPDATE;
            SELECT COUNT(*) INTO conflicts FROM (
                SELECT valid_to_ms, LEAD(valid_from_ms) OVER (
                    PARTITION BY customer_id ORDER BY valid_from_ms) AS next_start
                FROM bs_customer_link WHERE subject_id = token
            ) WHERE next_start IS NOT NULL AND (valid_to_ms IS NULL OR valid_to_ms > next_start);
            IF conflicts > 0 THEN
                RAISE_APPLICATION_ERROR(-20041, 'Overlapping customer and instrument periods');
            END IF;
            token := touched.NEXT(token);
        END LOOP;
    END AFTER STATEMENT;
END;
/

-- Resolve each payment leg separately, including unmapped subjects. Do not rely on
-- asynchronously replicated edges, or combine joint owners in a Cartesian product.
CREATE OR REPLACE VIEW bs_tx_customer_v AS
WITH extracted AS (
    SELECT t.transaction_id, t.revision, t.event_time_ms, j.payment_status,
           j.amount_minor, j.currency_code, j.sender_id, j.receiver_id, j.card_id
    FROM bs_transaction t,
        JSON_TABLE(t.payload, '$' ERROR ON ERROR COLUMNS (
            payment_status VARCHAR2(16 CHAR) PATH '$.status',
            amount_minor NUMBER(19) PATH '$.amountMinor',
            currency_code VARCHAR2(3 CHAR) PATH '$.currency',
            sender_id VARCHAR2(128 CHAR) PATH '$.senderId',
            receiver_id VARCHAR2(128 CHAR) PATH '$.receiverId',
            card_id VARCHAR2(128 CHAR) PATH '$.cardId' NULL ON EMPTY
        )) j
), legs AS (
    SELECT transaction_id, revision, event_time_ms, payment_status, amount_minor, currency_code,
           payment_role, CASE payment_role WHEN 'CARD' THEN 'CARD:' ELSE 'ACCOUNT:' END || token AS subject_id
    FROM extracted UNPIVOT EXCLUDE NULLS (
        token FOR payment_role IN (sender_id AS 'SENDER', receiver_id AS 'RECEIVER', card_id AS 'CARD')
    )
)
SELECT p.transaction_id, p.revision, p.event_time_ms, p.payment_status, p.amount_minor,
       p.currency_code, p.payment_role, p.subject_id, l.customer_id, l.relationship_role,
       l.valid_from_ms, l.valid_to_ms, l.source_ref
FROM legs p LEFT JOIN bs_customer_link l
    ON l.subject_id = p.subject_id AND l.valid_from_ms <= p.event_time_ms
    AND (l.valid_to_ms IS NULL OR p.event_time_ms < l.valid_to_ms);

-- Database clock, UTC epoch milliseconds, independent of session time zone.
CREATE OR REPLACE VIEW bs_profile_clock_v AS
SELECT TRUNC((CAST(utc_now AS DATE) - DATE '1970-01-01') * 86400000)
       + TRUNC(MOD(EXTRACT(SECOND FROM utc_now), 1) * 1000) AS as_of_ms
FROM (SELECT SYS_EXTRACT_UTC(SYSTIMESTAMP) AS utc_now FROM dual);

CREATE OR REPLACE VIEW bs_current_link_v AS
SELECT l.customer_id, l.subject_id, l.relationship_role, l.valid_from_ms, l.valid_to_ms,
       l.source_ref, k.as_of_ms
FROM bs_customer_link l CROSS JOIN bs_profile_clock_v k
WHERE l.valid_from_ms <= k.as_of_ms AND (l.valid_to_ms IS NULL OR k.as_of_ms < l.valid_to_ms);

-- Current instrument context only. No inference of personal responsibility from a signal.
-- Preserve separate subjects and scopes. Select payloads only after ranking.
CREATE OR REPLACE VIEW bs_customer_feature_v AS
SELECT x.customer_id, x.subject_id, x.relationship_role, x.as_of_ms, x.signal_id, x.revision,
       x.algorithm, x.feature_scope, x.event_time_ms, r.received_at, r.payload
FROM (
    SELECT l.customer_id, l.subject_id, l.relationship_role, l.as_of_ms,
           s.signal_id, s.revision, s.algorithm, s.feature_scope, s.event_time_ms,
           ROW_NUMBER() OVER (PARTITION BY l.customer_id, l.subject_id, s.algorithm, s.feature_scope
               ORDER BY s.event_time_ms DESC, s.revision DESC, s.signal_id) AS rn
    FROM bs_current_link_v l JOIN bs_signal_current s ON s.subject_id = l.subject_id
    WHERE s.active = 1 AND s.event_time_ms BETWEEN l.as_of_ms - 86400000 AND l.as_of_ms
      AND s.event_time_ms >= l.valid_from_ms
      -- A five-minute counter describes the entire pane preceding its timestamp.
      AND (s.algorithm NOT IN ('VELOCITY','FAN_IN','FAN_OUT','SHARED_IDENTIFIER','NEIGHBORHOOD_SKETCH')
           OR s.event_time_ms - 300000 >= l.valid_from_ms)
) x JOIN bs_signal_revision r ON r.signal_id = x.signal_id AND r.revision = x.revision
WHERE x.rn = 1;

-- One row per registered customer, including customers with no instruments or activity.
CREATE OR REPLACE VIEW bs_customer_profile_v AS
WITH instruments AS (
    SELECT customer_id,
           COUNT(CASE WHEN subject_id LIKE 'ACCOUNT:%' THEN 1 END) AS account_count,
           COUNT(CASE WHEN subject_id LIKE 'CARD:%' THEN 1 END) AS card_count,
           JSON_ARRAYAGG(JSON_OBJECT('subjectId' VALUE subject_id, 'role' VALUE relationship_role,
               'validFromMs' VALUE valid_from_ms, 'validToMs' VALUE valid_to_ms)
               ORDER BY subject_id RETURNING CLOB) AS instruments_json
    FROM bs_current_link_v GROUP BY customer_id
), observations AS (
    SELECT customer_id, COUNT(*) AS feature_count, MAX(event_time_ms) AS latest_signal_ms,
           MAX(received_at) AS latest_receipt
    FROM bs_customer_feature_v GROUP BY customer_id
)
SELECT c.customer_id, c.customer_status, k.as_of_ms, NVL(i.account_count, 0) AS account_count,
       NVL(i.card_count, 0) AS card_count, COALESCE(i.instruments_json, TO_CLOB('[]')) AS instruments_json,
       NVL(o.feature_count, 0) AS feature_count, o.latest_signal_ms, o.latest_receipt
FROM bs_customer c CROSS JOIN bs_profile_clock_v k
LEFT JOIN instruments i ON i.customer_id = c.customer_id
LEFT JOIN observations o ON o.customer_id = c.customer_id;
