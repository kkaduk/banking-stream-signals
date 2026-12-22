# Customer attribution and current profiles in Oracle AI Database 26ai

A payment can involve three different people. A company can own the funding account, an employee can hold the card and a supplier can own the destination account. The same person may also occupy two roles. The database preserves these distinctions. No rule infers legal ownership from a shared token or a transfer.

[Install the schema](src/main/resources/oracle/customer-profile.sql) · [Run the assertions](src/test/resources/oracle/customer-profile-test.sql) · [Interpret detector output](../signal-demo/docs/field-guide.md) · [Production design](../docs/architecture/enterprise.md)

## Two questions, two clocks

| Question | Read | Time and unit of observation |
| --- | --- | --- |
| Who was linked to the account or card when this payment took place? | `bs_tx_customer_v` | Latest corrected transaction's `event_time_ms`. One row per transaction leg and matching customer. Unresolved legs have a null customer. |
| Which instruments are linked now? | `bs_current_link_v` | One row per active customer and instrument relationship, evaluated against the database UTC clock in `bs_profile_clock_v`. |
| What is the current picture for one client? | `bs_customer_profile_v` | One row per registered customer, including a customer with no instruments or observations. |
| Why does a feature appear? | `bs_customer_feature_v` | Latest qualifying active occurrence per current customer, instrument, algorithm and scope, with exact signal revision and JSON evidence. |

The transaction feed already has `senderId`, `receiverId`, optional `cardId` and `eventTime`. Keep `TransactionEvent` v1. The authoritative customer registry supplies separate effective-dated records. This also handles a late correction to a relationship without changing a payment or publishing personal details to every Kafka consumer. Scope tokens by originating institution and system **before** ingestion. Both producers must use precisely the same tokens, including case. Never put a PAN or customer name in a token.

## Installation and verification

Run the following in a fresh application schema using SQL*Plus from the project root. For an existing installation skip the base schema. The owner needs the [base grants](README.md), tablespace quota, `CREATE VIEW` and `CREATE TRIGGER`. In the demo the initializer performs both installation steps. The new script uses existence checks for tables and indexes and replaces views and the guard trigger. It does not migrate incompatible pre-existing table definitions.

```sql
WHENEVER SQLERROR EXIT FAILURE ROLLBACK
@signal-oracle/src/main/resources/oracle/schema.sql
@signal-oracle/src/main/resources/oracle/customer-profile.sql
SELECT object_name, status FROM user_objects
 WHERE object_name LIKE 'BS_%' AND status <> 'VALID';
```

Run `@signal-oracle/src/test/resources/oracle/customer-profile-test.sql` **in a dedicated disposable test session**. It rolls back the session's changes. Expect `Customer profile assertions passed`. The fixture checks both sides of a transfer of ownership, shared accounts, card expiry, missing and optional legs, corrections, overlapping inserts and updates, inactive and future links, freshness, scope separation and feature fallback after withdrawal. The base transaction and signal projections remain unchanged. The installation deliberately creates **no real customer links**. The browser, entity endpoints and Kafka feature job remain subject-based. These new customer reads are SQL views.

## Relationship model

```mermaid
erDiagram
  BS_CUSTOMER ||--o{ BS_CUSTOMER_LINK : holds
  BS_INSTRUMENT ||--o{ BS_CUSTOMER_LINK : identifies
  BS_CUSTOMER {
    string customer_id PK
    string customer_status
  }
  BS_INSTRUMENT {
    string subject_id PK
  }
  BS_CUSTOMER_LINK {
    string subject_id PK,FK
    string customer_id PK,FK
    number valid_from_ms PK
    number valid_to_ms
    string relationship_role
    string source_ref
  }
```

- A customer has a bank-issued opaque key and an administrative status of `ACTIVE`, `RESTRICTED` or `CLOSED`. The status is descriptive. Changing it does not end contracts or authorize access.
- An instrument is a typed token, `ACCOUNT:<senderId>`, `ACCOUNT:<receiverId>` or `CARD:<cardId>`. It exists independently of traffic. Graph vertices can arrive after the master data. Conversely, an unregistered identifier in a payment stays visible.
- An account role is `OWNER`, `JOINT_OWNER` or `SIGNATORY`. A card role is `HOLDER` or `ADDITIONAL_HOLDER`. One role per customer and instrument is allowed at an instant. Different customers may hold overlapping relationships. This is intentionally a many-to-many model. A card occurrence is a separate observed payment leg. No permanent funding-account relationship is inferred.
- Validity is **[valid_from_ms, valid_to_ms)** in Unix milliseconds. Null end means open-ended. A boundary belongs to the new record. The source reference identifies the master record or change ticket. An interval cannot have zero or negative length.
- The trigger locks the parent instrument in the statement's final phase and checks consecutive starts for each customer. Under Oracle's default read-committed isolation, concurrent edits for one instrument serialize before validation. Keep edits for a transfer in one short transaction. Close the prior interval before opening the replacement. Use consistent instrument ordering across statements and retry the whole transaction on a deadlock. Payments never acquire this master-data lock.
- Validity represents business time according to the **currently corrected registry**. It does not preserve what an operator knew last month. Retain the source change log separately. To support as-known-at audits add immutable mapping versions with recording times and source sequence, transaction revisions, and the attribution version used for each decision.

### Example master-data transfer

Here `1800000000000` is an illustrative handover instant H. The card stays with the previous holder until H + 60 seconds. Use a test schema. The example runs without committing so a reader can roll it back.

```sql
INSERT INTO bs_customer(customer_id) VALUES ('C1');
INSERT INTO bs_customer(customer_id) VALUES ('C2');
INSERT INTO bs_instrument VALUES ('ACCOUNT:A');
INSERT INTO bs_instrument VALUES ('CARD:K');
INSERT INTO bs_customer_link VALUES ('ACCOUNT:A','C1','OWNER',0,1800000000000,'core-100');
INSERT INTO bs_customer_link VALUES ('ACCOUNT:A','C2','OWNER',1800000000000,NULL,'core-101');
INSERT INTO bs_customer_link VALUES ('CARD:K','C1','HOLDER',0,1800000060000,'cards-71');
INSERT INTO bs_customer_link VALUES ('CARD:K','C2','HOLDER',1800000060000,NULL,'cards-72');

INSERT INTO bs_transaction VALUES ('example-t',1,1800000000000,
  '{"transactionId":"example-t","revision":1,"eventTime":1800000000000,"senderId":"A","receiverId":"B","cardId":"K","amountMinor":350,"currency":"PLN","status":"POSTED"}');
SELECT payment_role, subject_id, customer_id, relationship_role, source_ref
  FROM bs_tx_customer_v WHERE transaction_id='example-t' ORDER BY payment_role;
ROLLBACK;
```

| Leg | Subject | Customer at H | Explanation |
| --- | --- | --- | --- |
| CARD | CARD:K | C1 | The separate card handover has not occurred yet. |
| RECEIVER | ACCOUNT:B | null | No valid relationship was supplied. Keep the unmatched leg for follow-up. |
| SENDER | ACCOUNT:A | C2 | The account handover took effect exactly at H. |

For a payment without a card there is no card row. For two owners of A there are two sender rows. A joint beneficiary does not multiply the sender rows. All statuses remain queryable. A higher transaction revision replaces the prior JSON and time. A reversal remains visible as `REVERSED`. Count only `POSTED` for a current posted-activity report. Use the source's original payment time if a reversal analysis needs original ownership and the new revision carries a different time.

## Current profile and investigation

```sql
SELECT customer_id, customer_status, as_of_ms, account_count, card_count,
       instruments_json, feature_count, latest_signal_ms, latest_receipt
FROM bs_customer_profile_v WHERE customer_id = :customer_id;

SELECT subject_id, relationship_role, algorithm, feature_scope, signal_id, revision,
       event_time_ms, received_at, payload
FROM bs_customer_feature_v WHERE customer_id = :customer_id
ORDER BY event_time_ms DESC, signal_id;
```

`account_count` includes linked signatories. `instruments_json` lists each subject, role and valid interval, ordered by subject ID. The empty value is `[]`. `feature_count` counts surviving subject and scope combinations, not payments or cases. `latest_signal_ms` is the maximum event time among those features. `latest_receipt` is the most recent database receipt among them, possibly for a different occurrence. Both are null when no features qualify. `as_of_ms` is the evaluation clock, **not** a guarantee that every upstream partition has caught up. Use a short read-only transaction for consistent base rows across drill-downs. For an exact common cutoff across multiple queries, bind a single evaluation time in equivalent joins because the clock can advance between statements.

The proposed default is a rolling **24-hour event-time** view. It excludes future signals and requires current membership covering the signal time. Five-minute counters and sketches also require membership at pane start. When a relationship ends exactly at pane end, the former holder is no longer current and the incoming holder cannot inherit that pane. A null scope is a family of its own. Ties use descending revision then ascending signal ID, consistent with the Oracle entity query. Withdrawing the latest occurrence can expose a previous active one. Full history stays in `bs_signal_revision`. The database view expires observations as the clock advances, even without new events.

**Interpretation boundary.** A signal concerns an instrument. A relay can span a handover, a graph signal can refer to an older edge and a two-hop sketch may start before its five-minute pane. These are investigation leads. For decisions use `bs_tx_customer_v` for each actual transaction at its own time and role. A graph neighbor ID may be a subject rather than a transaction. Evidence arrays may be shortened. Never expose another holder's raw evidence through an unrestricted client-facing endpoint.

### Keep financial totals independent of signal counts

```sql
WITH outgoing AS (
    SELECT DISTINCT customer_id, transaction_id, revision, currency_code, amount_minor
    FROM bs_tx_customer_v
    WHERE customer_id = :customer_id AND payment_role = 'SENDER'
      AND relationship_role IN ('OWNER','JOINT_OWNER') AND payment_status = 'POSTED'
      AND event_time_ms >= :from_ms AND event_time_ms < :to_ms
)
SELECT currency_code, COUNT(*) AS payments, SUM(amount_minor) AS total_minor
FROM outgoing GROUP BY currency_code;
```

This measures full outgoing exposure per linked owner. Bank-wide totals must deduplicate payment IDs across joint owners. Separate inbound, outbound and card involvement. Never add amounts across currencies. For unmapped legs filter `customer_id IS NULL` and investigate source coverage, contractual gaps, token namespace and late registry loads. For demo replay the exact run prefix and shifted timestamps matter.

## Operating the model

Load customers and instruments before links through a restricted master-data process. Validate completeness by source and role, including unmatched internal accounts. External beneficiaries may legitimately remain unmatched. A corrected period changes the next query immediately. Keep raw relationship history and restrict direct updates, especially deletes. Do not grant the demo owner to consumer applications.

Use the transaction key or a bounded time range. The transaction view expands JSON at read time. For high-volume reporting persist the three leg keys, partition the history by time and incrementally refresh affected customers. Plan expiry work even when no new payments arrive. Profile queries aggregate active instruments and recent signals. Check execution plans under representative skew before making them an online dependency. See the [capacity and recovery plan](../docs/architecture/enterprise.md).

Oracle 26ai references for the SQL used here include [JSON_TABLE](https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/JSON_TABLE.html), [JSON_ARRAYAGG with ordered CLOB output](https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/JSON_ARRAYAGG.html) and [transaction control and row locking](https://docs.oracle.com/en/database/oracle/oracle-database/26/lnpls/transaction-processing-and-control.html).
