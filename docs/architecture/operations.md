# Operating the delivery and recovery pipeline

The same v1 transaction can be submitted as before. One Kafka cluster and one institution own a schema. Use globally scoped source tokens inside that boundary. The Oracle profile is the source for current customer context. The Kafka vector is a short-lived cache for quick decisions. Use the receipt and revision journals for investigations that require every recorded observation.

## Install and migrate

1. Stop old projectors and graph schedulers at a recorded boundary. Save the Flink state, broker group positions, topic IDs, partition counts, beginning offsets and committed end offsets. Back up Oracle. Deploy the new [topic definitions](../../ops/create-topics.sh) before the producers. Keep the two new delete-retained topics `transactions.decisions.v1` and `signals.repair.v1`. The script creates missing topics. Check existing replication, minimum ISR and retention separately.
2. On Oracle AI Database 26ai install [schema.sql](../../signal-oracle/src/main/resources/oracle/schema.sql) once, then [delivery.sql](../../signal-oracle/src/main/resources/oracle/delivery.sql) and [customer-profile.sql](../../signal-oracle/src/main/resources/oracle/customer-profile.sql). Existing v1 databases need the latter two scripts. Keep the schema owner separate from runtime identities. Grant projection access to the journals, current tables and queues. Give the analyst service read access to investigation views, grants and required query tables and insert access to the lookup audit. Reserve grant changes and repair resolution for separate operators. Existing users and objects require explicit privilege review.
3. For an upgrade, historical raw records may have no decision. Run an isolated intake replay over the retained history using the same lifecycle policy and a fresh group. Validate its decision output against archived positions. Backfill missing decisions with the original locator in an isolated migration before certifying those ranges. Do not mix a second live lifecycle writer with the primary. Keep previously lost intervals in the incident record. A new Oracle cursor begins at the earliest **retained** position. It makes no claim about older history.
4. Choose the combined job or the split jobs. Use a migration rehearsal for topology changes, TTL changes and savepoint compatibility. The split path recomputes watermarks on accepted observations. Compare late records and completed panes under realistic out-of-order arrival. Keep the old groups, savepoint and schema backup until the new intervals reconcile.
5. Start the projection against the new schema, then graph replicas, auditor and API. Drain backlog before enabling live decisions. Roll back with the original jobs and compatible savepoint against a matching snapshot. A group offset alone lacks Flink's keyed state. Never reuse a receipt namespace with a recreated topic.

## Separate failure domains

[submit-split-job.sh](../../ops/submit-split-job.sh) submits one job to a configured Flink cluster. Install the storage plugin and configure JobManager failover, durable HA metadata, shared checkpoint and savepoint storage, and spare slots at cluster level. Each job has a distinct checkpoint path. The default script requires existing group offsets. On a new isolated deployment only, bootstrap once with `FLINK_STRICT_OFFSETS=false` after checking every retained start. Once checkpoints and group offsets are present use strict starts. For recovery set `FLINK_RESTORE_URI` separately for the affected job. The routine restart strategy retries after ten seconds. Monitor persistent failures.

```bash
export KAFKA_BOOTSTRAP_SERVERS=broker-a:9092,broker-b:9092
export FLINK_DEPLOYMENT=bank-a-production-v1
export FLINK_CHECKPOINT_ROOT=s3://example-bank/flink
export FLINK_PARALLELISM=8
for job in intake counters sequences motifs connectivity features; do
    ops/submit-split-job.sh "$job"
done
```

Tune each invocation independently. The six job names cover one lifecycle authority, star counters, CEP and adjacency, transfer motifs, Union-Find and the vector cache. Detector groups and transactional IDs use sorted provider names as suffixes. Changing a grouping creates new identities. Do not run overlapping detector sets. Use `FLINK_KEEP_REVISIONS=true` on a new intake job when the last revision and posting flag must survive indefinitely. The default 48-hour lifecycle TTL uses processing time. Keeping state indefinitely requires a measured capacity plan. It does not retain every version in Flink.

The service runs seven topic roles per `KAFKA_PROJECTION_WORKERS` unit. Set identical `KAFKA_PROJECTION_GROUP` values across projection replicas. Tune `KAFKA_PROJECTION_BATCH_SIZE` between 1 and 1,000. Size the JDBC pool per role and cap total sessions across replicas. Use `KAFKA_PROJECTION_ENABLED=false` on dedicated API, graph or audit hosts. Disable `SIGNAL_API_ENABLED` on processing-only hosts. Deploy `GRAPH_WORKER_ENABLED=true` on graph replicas. Grant the Kafka clients metadata access and use protected credentials and transport for all connections. Provision replication and database failover across failure domains separately. The demo provides neither.

## Verify the chain of custody

`SourceInventory` checks Kafka cluster and topic IDs on projection assignment and on audit scans. `ProjectionStore` increments an Oracle fence on assignment. Each batch checks that fence and the expected previous position. It persists physical deliveries, including repeats, and applies set operations within one transaction per partition slice. A Kafka commit follows the Oracle commit. Reassignment seeks to Oracle progress. An invalid position, changed identity or stale fence stops the affected work. Investigate before restoring the matching archive and state.

| Input | Meaning in Oracle |
| --- | --- |
| Raw Kafka value | `bs_delivery` retains the timestamp and exact value as `BASE64:…` or `NULL` for a tombstone. Keys and headers are outside the archive. Base64 provides no confidentiality. Restrict access, encrypt backups, plan retention and account for encoding, indexes, redo and duplicate storage. |
| Input decision | `entity_id` holds `topic:partition:offset`. `ACCEPTED` records carry the original transaction and `firstPosted`. `LATE` can still change canonical state and edges. `DUPLICATE`, `STALE`, `CONFLICT` and `INVALID` do not enter online detection. |
| Edge and canonical records | The receipt stores every observed version. Current tables take the highest revision. Edge changes merge distinct vertices before edges. |
| Signal delivery | Repeated equivalent revisions retain distinct receipts. A different payload at an immutable revision opens `PAYLOAD_CONFLICT`. Invalid wire values and signals in the wrong lane enter quarantine. The current row cannot roll back to an older revision. |
| Coverage issue | `bs_open_repair_v` includes the affected key, interval in the JSON body and reason. Check correction, late and missing-predecessor cases, buffer overflow, approximation, split-job lateness and cache limits. One payment can open multiple incidents. Truncated graph samples remain visible on their signal envelopes. |

Enable `SIGNAL_AUDIT_ENABLED=true`. For N independent readers configure `SIGNAL_AUDIT_SHARDS=N` and one `SIGNAL_AUDIT_SHARD` per integer from 0 to N−1. Monitor the presence of every reader. Partition assignment uses the remainder after division by N. Each scan verifies up to `SIGNAL_AUDIT_MAX_BATCHES` batches per assigned partition, default 8, then waits `SIGNAL_AUDIT_DELAY`, default 500 ms. Audit reads use committed isolation and no consumer group commits. Backlog can include control records and transactions still awaiting their decision. An exception while decisions catch up can clear on the next scan.

```sql
SELECT p.topic, p.partition_id, p.start_offset, p.next_offset,
       COALESCE(MAX(a.until_offset), p.start_offset) verified_next,
       MAX(a.verified_at) last_verified
FROM bs_partition_progress p LEFT JOIN bs_audit_range a
  ON a.topic=p.topic AND a.partition_id=p.partition_id
WHERE p.topic IN ('transactions.raw.v1','signals.online.v1','signals.graph.v1')
GROUP BY p.topic, p.partition_id, p.start_offset, p.next_offset
ORDER BY 1,2;

SELECT reason, COUNT(*) open_cases, MIN(opened_at) oldest
FROM bs_open_repair_v GROUP BY reason;
```

Check the inventory against **all broker partitions** and compare `verified_next` to a frozen committed end for each. The independent reader compares raw values and requires one recorded decision per observed source position at verification time. For both signal lanes it checks physical positions in both directions, payload, immutable revision and the current revision lower bound. Verification stops before a mismatched batch. A verified range records the outcome at that time. Schedule independent historical reviews for subsequent changes. The audit cannot prove detector recall, validate the correctness of a classification or discover input missing before Kafka acknowledgement.

Monitor [alerts](../../ops/prometheus-rules.yml), open incidents, checkpoint completion, broker retention headroom and the age of the oldest pending graph work. Keep sufficient retained history for the largest outage plus catch-up and investigation. A rejected record's notification can repeat. Deduplicate it by source position. Freeze conflicting revisions, recover the original bytes, compare policy and evidence, and resolve the incident only after independent verification. Marking `resolved_at` requires a `resolution`. It never rewrites an immutable receipt or advances the audit.

## Graph processing and investigation

A worker first waits the configured settle delay, leases pending seeds, then freezes Kafka end positions for every edge partition including pending transactions. The committed projection must reach those positions with no unresolved edge quarantine. A frozen barrier is a minimum coverage point. The consistent traversal can include more recent projected edges within business time. Later changes can require a new assessment. `bs_graph_assessment` records the barrier and computed output count, including zero. Automatic dependency tracking for revised edges remains outstanding.

Oracle locks claimed rows briefly. The worker and fencing token identify the owner. Set `GRAPH_LEASE` above measured batch runtime including barrier waits and Kafka delivery. After expiry another worker can reclaim a row. A stale claim cannot stage results or mark a publication complete. Staging commits the optional vector, outputs, assessment and processed revision together. The relay takes the oldest unpublished revision per signal and acknowledges Kafka before marking it published. A delayed or restarted producer can redeliver. Consumers must select the highest logical revision.

The API requires a TLS-authenticated client certificate by default. Configure the Spring HTTPS connector with a server identity, trust store and `server.ssl.client-auth=need`. Preserve end-to-end TLS to the service. Forwarded identity headers are ignored. The demo explicitly disables this protection on its isolated network. Restrict Actuator separately. Each lookup requires `X-Investigation-Purpose` and a time-limited exact grant in the institution's schema. The identity is the lowercase 64-character SHA-256 fingerprint of the leaf certificate in DER form. Use individually attributable certificates. Provision a new grant on rotation.

```sql
INSERT INTO bs_access_grant(client_sha256,purpose,operation,resource_id,valid_to)
VALUES (:client_fingerprint,'CASE_REVIEW','profile',:customer_id,SYSTIMESTAMP + INTERVAL '1' HOUR);
```

`GET /api/v1/customers/{customerId}/profile` returns counts, administrative status and timestamps. It excludes names, identifiers of connected instruments and underlying evidence. The other grant operations are `features`, `signals` and `neighborhood` for the typed subject, and `signal` for one signal ID. These grant access to full investigation evidence including related tokens. Keep them separate from summary permissions. The API records approvals and denials in `bs_access_audit` before querying. Unavailable authorization storage prevents access. See the [API contract](../openapi.yaml).

## Restate a bounded correction

Use [CorrectionReplay](../../signal-flink/src/main/java/io/bankstream/flink/CorrectionReplay.java) in a restricted environment. Freeze the source and baseline at a known cutoff. Prepare complete JSON Lines exports of validated transaction versions with relevant history and all current signals including inactive ones in the requested scope. Include all contributing counterparties and preceding windows and epochs. Repeat for every impacted subject and family. The tool checks row counts, conflicting revisions and duplicate baseline keys. Counts alone cannot prove a complete export.

```json
{"subject":"ACCOUNT:sink","algorithm":"FAN_IN","scope":"INCOMING:PLN","from":1,"until":300001,"transactionRows":4,"baselineRows":1}
```

```bash
java -cp "signal-flink/target/signal-flink-1.0.0-SNAPSHOT-job.jar:$FLINK_HOME/lib/*" \
  io.bankstream.flink.CorrectionReplay manifest.json transactions.jsonl current.jsonl changes.jsonl
```

The business-time interval includes `from` and excludes `until`. The tool loads the bounded set in memory, takes each transaction's highest version, sorts by event time and ID and reruns the registered detectors locally. This restates corrected facts. Live first-post order and historical late decisions can produce different results. Pass the original detector settings after the four paths. A reported coverage exception stops the export. For each scoped occurrence it proposes a new signal, a higher revision or a withdrawal. Unchanged observations yield no output. It refuses to overwrite an existing file.

Review withdrawals against the complete baseline and recheck revision ownership immediately before any controlled publication. The command has no live writer. Unattended correction publication, graph dependency invalidation, full archive restore and cross-site failover require separate release work.

## Reproduce the integration checks

Use a **disposable** single-partition Kafka broker with transaction support and an isolated 26ai schema containing all three scripts. The tests create missing topics, write synthetic data and exercise worker recovery. Supply `IT_KAFKA`, `IT_ORACLE_URL`, `IT_ORACLE_USER` and `IT_ORACLE_PASSWORD` through the test environment.

```bash
mvn -Dtest='*Test,LifecycleAndDetectorIT,MotifDataStreamIT,DemoFixtureIT,OracleDeliveryIT,FlinkKafkaIT,KafkaDeliveryIT' \
    -Dsurefire.failIfNoSpecifiedTests=false verify
```

These checks exercise functional recovery and real committed delivery on local infrastructure. Run the [capacity and failure qualification plan](enterprise.md) on the intended topology before committing to an operating rate.
