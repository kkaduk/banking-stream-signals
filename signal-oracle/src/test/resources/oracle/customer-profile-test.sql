-- Run in a dedicated SQL*Plus session on an isolated schema after both installation scripts.
WHENEVER SQLERROR EXIT FAILURE ROLLBACK
SET SERVEROUTPUT ON
DECLARE
    now_ms NUMBER;
    boundary NUMBER;
    n NUMBER;
    PROCEDURE expect(actual NUMBER, expected NUMBER, reason VARCHAR2) IS
    BEGIN
        IF actual IS NULL OR actual <> expected THEN
            RAISE_APPLICATION_ERROR(-20042, reason || ', got ' || actual || ', expected ' || expected);
        END IF;
    END;
    PROCEDURE observation(id VARCHAR2, at_ms NUMBER, alg VARCHAR2, scope_key VARCHAR2,
                          rev NUMBER DEFAULT 1, enabled NUMBER DEFAULT 1) IS
    BEGIN
        INSERT INTO bs_signal_revision(signal_id, revision, payload) VALUES
            (id, rev, JSON_OBJECT('signalId' VALUE id, 'revision' VALUE rev));
        DELETE FROM bs_signal_current WHERE signal_id = id;
        INSERT INTO bs_signal_current(signal_id, revision, event_time_ms, algorithm, subject_id, feature_scope, active)
            VALUES (id, rev, at_ms, alg, 'ACCOUNT:test-A', scope_key, enabled);
    END;
BEGIN
    SELECT as_of_ms INTO now_ms FROM bs_profile_clock_v;
    boundary := now_ms - 3600000;
    INSERT INTO bs_customer(customer_id) VALUES ('old-test');
    INSERT INTO bs_customer(customer_id) VALUES ('new-test');
    INSERT INTO bs_customer(customer_id) VALUES ('joint-test');
    INSERT INTO bs_instrument VALUES ('ACCOUNT:test-A');
    INSERT INTO bs_instrument VALUES ('CARD:test-K');
    INSERT INTO bs_customer_link VALUES ('ACCOUNT:test-A','old-test','OWNER',0,boundary,'a1');
    INSERT INTO bs_customer_link VALUES ('CARD:test-K','old-test','HOLDER',0,boundary,'k1');
    INSERT INTO bs_customer_link VALUES ('ACCOUNT:test-A','new-test','OWNER',boundary,NULL,'a2');
    INSERT INTO bs_customer_link VALUES ('CARD:test-K','new-test','HOLDER',boundary,NULL,'k2');
    INSERT INTO bs_customer_link VALUES ('ACCOUNT:test-A','joint-test','JOINT_OWNER',0,NULL,'a3');
    INSERT INTO bs_customer_link VALUES ('CARD:test-K','old-test','HOLDER',now_ms+86400000,NULL,'k3');

    BEGIN
        UPDATE bs_customer_link SET valid_to_ms = now_ms + 86400001 WHERE source_ref = 'k1' AND customer_id='old-test';
        RAISE_APPLICATION_ERROR(-20043, 'Overlapping update accepted');
    EXCEPTION WHEN OTHERS THEN IF SQLCODE <> -20041 THEN RAISE; END IF;
    END;
    BEGIN
        INSERT INTO bs_customer_link VALUES ('ACCOUNT:test-A','new-test','SIGNATORY',now_ms,NULL,'bad');
        RAISE_APPLICATION_ERROR(-20044, 'Overlapping insert accepted');
    EXCEPTION WHEN OTHERS THEN IF SQLCODE <> -20041 THEN RAISE; END IF;
    END;
    INSERT INTO bs_transaction VALUES ('tx-test',1,boundary-1,
        '{"senderId":"test-A","receiverId":"external","cardId":"test-K","amountMinor":350,"currency":"PLN","status":"POSTED"}');
    SELECT COUNT(*) INTO n FROM bs_tx_customer_v WHERE transaction_id='tx-test' AND customer_id='old-test';
    expect(n,2,'Old account and card holder before change');
    SELECT COUNT(*) INTO n FROM bs_tx_customer_v WHERE transaction_id='tx-test' AND customer_id IS NULL AND payment_role='RECEIVER';
    expect(n,1,'Unknown beneficiary retained');
    UPDATE bs_transaction SET revision=2, event_time_ms=boundary WHERE transaction_id='tx-test';
    SELECT COUNT(*) INTO n FROM bs_tx_customer_v WHERE transaction_id='tx-test' AND customer_id='new-test' AND revision=2;
    expect(n,2,'Both links change at the inclusive start');
    SELECT COUNT(*) INTO n FROM bs_tx_customer_v WHERE transaction_id='tx-test' AND customer_id='old-test';
    expect(n,0,'Old exclusive end');
    SELECT COUNT(*) INTO n FROM bs_tx_customer_v WHERE transaction_id='tx-test' AND payment_role='SENDER';
    expect(n,2,'Joint ownership');
    UPDATE bs_transaction SET revision=3, payload=
        '{"senderId":"external","receiverId":"test-A","amountMinor":350,"currency":"PLN","status":"REVERSED"}'
        WHERE transaction_id='tx-test';
    SELECT COUNT(*) INTO n FROM bs_tx_customer_v WHERE transaction_id='tx-test' AND payment_role='CARD';
    expect(n,0,'Absent card creates no leg');
    SELECT COUNT(*) INTO n FROM bs_tx_customer_v WHERE transaction_id='tx-test' AND payment_role='RECEIVER'
        AND customer_id='new-test' AND payment_status='REVERSED';
    expect(n,1,'Revised beneficiary and status');

    observation('prior-test',boundary-1,'RAPID_RELAY',NULL);
    observation('cross-test',boundary+1,'FAN_IN','INCOMING:PLN');
    observation('stale-test',now_ms-90000000,'TEMPORAL_CEP',NULL);
    observation('future-test',now_ms+86400000,'GRAPH_TAINT',NULL);
    observation('earlier-test',now_ms-30000,'VELOCITY','OUTGOING:PLN');
    observation('later-test',now_ms-20000,'VELOCITY','OUTGOING:PLN');
    observation('currency-test',now_ms-20000,'VELOCITY','OUTGOING:EUR');
    SELECT COUNT(*) INTO n FROM bs_customer_profile_v WHERE customer_id='old-test' AND account_count=0
        AND card_count=0 AND feature_count=0 AND JSON_QUERY(instruments_json, '$')='[]';
    expect(n,1,'Empty profile after expiry, future links excluded');
    SELECT COUNT(*) INTO n FROM bs_customer_profile_v WHERE customer_id='new-test' AND account_count=1
        AND card_count=1 AND feature_count=2 AND latest_signal_ms=now_ms-20000
        AND JSON_VALUE(instruments_json, '$[1].subjectId')='CARD:test-K';
    expect(n,1,'Current profile, family ranking, two scopes, no former owner signals');
    SELECT COUNT(*) INTO n FROM bs_customer_feature_v WHERE customer_id='joint-test';
    expect(n,4,'Longstanding co-owner retains prior observations within horizon');
    observation('later-test',now_ms-20000,'VELOCITY','OUTGOING:PLN',2,0);
    SELECT COUNT(*) INTO n FROM bs_customer_feature_v WHERE customer_id='new-test' AND signal_id='earlier-test';
    expect(n,1,'Withdrawal reveals previous active occurrence');
    DBMS_OUTPUT.PUT_LINE('Customer profile assertions passed');
    ROLLBACK;
END;
/
