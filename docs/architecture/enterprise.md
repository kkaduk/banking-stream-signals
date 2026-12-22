# Enterprise architecture review and delivery plan

## Decision for a production rollout

Use the current system for functional validation and workload characterization. **Do not certify it for 200,000 transactions per second or complete detection yet.** The pipeline can scale many independent accounts concurrently. Hot intermediaries, Oracle journal writes, verification scans and graph queues have materially different limits. A fast publisher can mask hours of downstream backlog.

**Implementation update.** The [operations guide](operations.md) describes the implemented code paths, migration steps, permissions, replay command and verification queries. The [customer model](../../signal-oracle/customer-profile.md) and [revision comparison query](../../ops/reconcile-signals.sql) remain available. The baseline review below records what motivated the changes. The implementation now includes these controls.

| Boundary | Implemented | Remaining work |
| --- | --- | --- |
| Source and delivery | Per-input decisions, archived values, Kafka identity checks, fenced partition receipts, set-based merges, payload conflicts, durable quarantine and independent raw and signal audits | Prove complete initial history, maintain archival retention and measure sustained audit and write rates |
| Flink | Optional separate intake and detector jobs, strict start option, optional permanent revision state, coverage incidents and timed vector expiry | Validate production HA, key skew, rescaling, serializer upgrades and differences in watermarks |
| Graph | Edge progress barriers, exclusive leases, stale claim fencing, transactional vector staging and ordered outbox claims | Automatically identify affected seeds, rebuild historical snapshots and handle repeated poison work |
| Investigation | Certificate and purpose grants, audited reads and aggregated customer profile endpoint, isolated replay and revision comparison | Integrate institutional identity lifecycle, authorize reviewed corrections and rehearse multi-site restoration |

### Define what “all signals” means

| Contract | Count and verify | What can still be missing today |
| --- | --- | --- |
| Source accountability | Every acknowledged raw data record is classified as accepted, duplicate/stale or invalid. Track late eligibility separately. | A missing input decision prevents independent source verification. A late record can be both canonical and rejected for online processing. |
| Detection coverage | Every eligible pattern under a versioned rule and event-time policy produces its expected logical observation, or a recorded coverage exception and a repair task. | Late arrivals, stale deduplication state, sampling, key caps, probabilistic estimates, shard splits and correction semantics affect eligibility or recall. |
| Delivery completeness | For every committed record on both signal topics, verify the exact ID, revision and equivalent payload in the immutable Oracle history, including inactive records. | A short retention period, quarantined input, conflicting duplicate or stuck partition can leave a gap. |
| Presentation freshness | A consumer knows which source partitions, rule versions and time horizon its display covers. | The lab stores samples. Kafka vectors select winners. The new profile uses current memberships and a 24-hour filter. None is the completeness ledger. |

A delivery guarantee cannot turn a bounded detector into an exhaustive search. Decide whether “all” means **all committed observations under the configured policy** or **every mathematically qualifying pattern**. The second requires an exact replay or overflow path for restricted rules, and a defined global graph and time cutoff. An ANN result or a local rank is a defined approximation, not an exhaustive list.

## Baseline review before the delivery changes

| Boundary and strength | Failure or scaling risk | Proposed change and release evidence |
| --- | --- | --- |
| [Kafka topics](../../ops/create-topics.sh) separate intake, accepted versions, edges, findings and features. Provisioning defaults to 24 partitions, 3 replicas, minimum 2 in sync. | These are creation defaults. Existing topics may differ. The demo has one broker. Retention and an earliest-offset restart can hide expired input. | Inventory actual topic config and replica placement. Size data and transaction state logs across failure domains. Record source watermarks and alert before the oldest unverified record expires. Fail closed on disallowed offset gaps. |
| [Lifecycle](../../signal-flink/src/main/java/io/bankstream/flink/CanonicalLifecycle.java) keys by transaction ID and applies monotone revisions. | A 48-hour processing-time TTL can forget an old posting. A reversal after expiry may no longer know which edges to deactivate. A correction does not retract the original online match. | Maintain an immutable source revision archive with event and recording times. Define maximum correction horizon and an exception route beyond it. Recompute affected windows, paths and seeds in isolation. Compare active sets and publish higher revisions or withdrawals. |
| [Flink](../../signal-flink/src/main/java/io/bankstream/flink/SignalPipeline.java) uses keyed state, stable operator IDs, RocksDB and checkpointed Kafka transactions. | Defaults include parallelism 1 and local checkpoint paths. Branches share the job and sink. Hot keys and a slow join can stall unrelated results. | HA job managers, shared durable checkpoint and savepoint storage, independent failure domains, tested rescaling and restart backoff. Set operator parallelism by measured state and CPU. Split heavy motif work from common intake through **one** accepted observation feed. |
| [Bounded detectors](../../signal-flink/src/main/java/io/bankstream/flink/detector) constrain per-key work and expose cap counters. | State grows with unique keys. A hub produces many pair matches. Observations dropped before emission cannot always carry a flag. Union-Find is shard-local. | Record exact overflow keys and affected intervals before discarding state. Spill to a durable repair queue. Combine additive counters and sketches through partial aggregates. Preserve order for CEP and maintain exact keyed joins or reconcile split paths. |
| [Projection](../../signal-service/src/main/java/io/bankstream/service/KafkaProjection.java) uses independent consumer groups, committed reads and DB commit before Kafka commit. | A batch currently issues SQL per row. Repeated vertex upserts serialize hubs. A permanent SQL error can stall retries. Identical ID/revision with conflicting content is treated as duplicate by the current store. | Stage batches with array DML, deduplicate vertex and key operations, merge sets, preserve **every** signal revision. Persist receipt, payload comparison and quarantine atomically before committing offsets. Benchmark database waits, redo, commit latency and lag. |
| [Graph worker](../../signal-service/src/main/java/io/bankstream/service/GraphWorker.java) shares a read-consistent sample across built-ins and stages results atomically. | A fixed delay cannot prove all edges arrived. Empty samples can be marked complete. Multiple workers can read the same seeds or outbox rows. Unrelated later edges do not reschedule seeds. | Gate on projection progress and event-time cutoffs. Add indexed ready queues, leases, fencing and selective invalidation. Test delayed edges, overlapping workers, lease expiry and publication retries. |
| [Feature job](../../signal-flink/src/main/java/io/bankstream/flink/view/FeatureView.java) coalesces updates and separates scope families. | 64 families, 16 KiB per input and 512 KiB signal budget. TTL does not publish an expiry notification. A withdrawal can reveal older results in SQL while Kafka removes the winner. | Publish an explicit freshness contract and per-subject coverage. Choose one winner and fallback policy for case systems. Emit expiry updates or enforce read-time expiry. Preserve all evidence outside the vector. |
| [Entity API](../../signal-service/src/main/java/io/bankstream/service/SignalQueryController.java) bounds query sizes and windows. | The lab has no customer-level entitlement checks. Compose maps the Oracle listener to all host interfaces by default. A complete profile can reveal other holders' activity. | Isolate demo and production. Put authorized investigation reads behind a gateway, scope by institution, subject and purpose, redact shared evidence and audit lookups. Keep ingestion, registry, analyst and administration privileges separate. |

## Deployment design and release targets

```mermaid
flowchart TD
  R[Replicated raw lifecycle log] --> L[One revision authority and input dispositions]
  L --> A[Durable accepted observations with first-post and late flags]
  L --> E[Edge revision log]
  A --> F[Independent keyed detector jobs]
  F --> S[Committed online and graph signal logs]
  E --> D[Oracle edge history and progress]
  S --> J[Signal revision journal and partition receipts]
  J --> Q[Eligible seed queue]
  D --> Q
  Q --> G[Leased graph workers and fenced outbox]
  G --> S
  S --> V[Scoped Kafka vectors]
  J --> P[Current Oracle profiles]
  M[Effective-dated customer registry] --> P
  R --> H[Replay archive]
  F --> X[Coverage exceptions]
  X --> H
  H --> B[Isolated recomputation and revision reconciliation]
  B --> S
  S --> C[Independent committed-range auditor]
  J --> C
```

Only explicitly allowed online algorithms can enqueue graph work. Graph outputs cannot recursively seed the same graph pipeline. Keep transaction paths independent of graph queries. Treat the customer registry as reference data with its own progress and correction log. Gate downstream features according to the required freshness of each source.

### 1. Stabilize source and signal identity

Keep v1 for the implemented customer joins. The existing `transactions.canonical.v1` contains the transaction body and omits the internal `firstPosted` decision. Running the current job once per detector would duplicate canonical and edge production. Split jobs now read `transactions.decisions.v1`, which carries the original source locator, observed time, outcome, available transaction and posting eligibility. The source topic binding supplies cluster identity. Explicit rule versions remain a future addition. Carry the original source locator through archives. Define how to distinguish original execution time from correction time upstream.

For a proposed signal v2 include detector and configuration versions, logical occurrence key, revision, active flag, observed interval, provenance references, seed ID and revision for graph outputs, sample cutoff, and coverage reasons. Keep a stable occurrence key across recomputations that replace a result. If the evidence defining the key changes, withdraw the old occurrence and insert the replacement. Allocate revisions through a single writer per key. A repeat with identical normalized content is safe to replay. Different content at the same identity and revision must create an incident. Store full evidence membership separately from the capped display list.

Use a compatibility rollout. Publish one shadow feed from the authoritative lifecycle stage, run a separate group with isolated transaction prefixes and output topics, compare logical results, then switch one consumer at a time. Preserve operator IDs and state serializer compatibility for ordinary upgrades. Use explicit migrations or isolated replay when keys or state definitions change. Roll back by restoring the last compatible savepoint and original consumers, without merging shadow alerts into live cases.

### 2. Make completeness measurable and repairable

**Available now.** Use [reconcile-signals.sql](../../ops/reconcile-signals.sql) with a CLOB bind supplied by an independent committed reader. It checks logical JSON equality, including retractions, against `bs_signal_revision` and checks that `bs_signal_current` has reached at least that revision. One output row corresponds to one submitted manifest record. A matching later revision alone cannot satisfy an absent historical one.

1. For **each partition of both topics**, record cluster and topic identity, the previous verified next offset, the earliest retained offset and an exclusive committed end boundary. Use an independent reader with `read_committed`, explicit assignment and no production group commits. Abort if the starting point has expired. Scan to the boundary and preserve observed positions. Offset differences alone include gaps such as control records and aborted transactions.
2. Export small JSON arrays in `:expected_signals`. Each element contains `topic`, `partition`, `offset` and `value`, where value is the original signal **object**. Keep malformed records in a separate restricted exception store with their positions. Never discard an export error or treat an empty export as proof of coverage.
3. After projection catch-up run the query on each batch, compare returned positions with the manifest, and persist the result and verified range. Example harness for one synthetic record follows. In a clean schema expect `MISSING_REVISION`.

```sql
VARIABLE expected_signals CLOB
BEGIN
  :expected_signals := '[{"topic":"signals.online.v1","partition":0,"offset":42,
    "value":{"signalId":"sample","algorithm":"FAN_IN","subjectId":"ACCOUNT:B",
      "transactionId":null,"eventTime":1800000000000,"revision":1,"active":true,
      "features":{"distinct_counterparties_5m":3},"evidence":["a","b","c"],
      "truncated":false,"scope":"INCOMING:PLN"}}]';
END;
/
@ops/reconcile-signals.sql
```

4. Retry `MISSING_REVISION` and `CURRENT_BEHIND` after checking offsets, projection exceptions and propagation time. For a durable gap, replay the archived range into a controlled projection repair process. For `PAYLOAD_CONFLICT` freeze the affected range and compare producer, policy and stored evidence. Replaying a duplicate key cannot overwrite the existing immutable revision. Reject `INVALID_MANIFEST` or SQL errors and fix the export. Advance the verification cursor only when all expected positions reconcile.
5. The query checks supplied observations only. It cannot discover omitted source partitions, lost pre-emission matches or extra database rows. A production auditor needs a persisted independent range inventory, reverse checks, a quarantine workflow and archival restore drills. Use separate counts for unique logical occurrences, revisions and physical deliveries.

**Implemented receipt protocol.** In one Oracle transaction, persist immutable revisions and current winners, store the source locator and outcome for every projected record, and advance a per-partition next offset only for the processed batch. Fence rebalanced writers by assignment generation and expected previous position. Commit Kafka offsets after that transaction. A crash before commit rolls back the batch. A crash between commits replays it idempotently. Retain the source journal longer than the worst outage, replay and investigation horizon. Quarantine with a durable payload reference and an owner. A quarantined valid signal is outstanding until recovered. Compare the independent audit stream to these receipts.

### 3. Coordinate graph workers

Record an edge-projection barrier per source partition for each cutoff, including idle-partition policy. A seed becomes ready only when all required barriers have passed and their writes are durable. A Kafka offset by itself does not order two different topics. For repeatable graph analysis retain versioned edges and a snapshot identifier. Schedule recomputation of affected seeds for late changes, backed by an index of subjects, evidence and time ranges. Do not rely solely on short evidence lists to find affected seeds.

Use a short locking transaction to claim ready rows with worker ID, lease expiry, retry count and a monotone fencing token. Oracle documents [row locking with SKIP LOCKED](https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/SELECT.html). Commit the claim before expensive graph reads. Recheck the token and seed revision on final staging, including any vector writes that must be consistent. Claim outbox rows independently, preserve order per signal, mark publication only after acknowledgement, reclaim expired leases and tolerate duplicate delivery. Partition by seed affinity and add fair scheduling between rules. Index unpublished rows and the oldest available work. Limit retry storms and surface permanently failing seeds. The implemented leases support multiple replicas. Verify throughput and claim expiry before increasing concurrency.

### 4. Protect performance under skew

| Planning example | Consequence at 200,000 new posted payments/s |
| --- | --- |
| Steady traffic, two optional tokens per payment | 60 million events per five-minute pane, 800,000 entity-role facts/s and 600,000 edge changes/s. One transaction merge plus three statements per edge gives about **2 million SQL executions/s** before signals, retries and identity lookups in the original per-record write path. The current projector merges sets per partition slice and adds a raw archive. Benchmark it separately. |
| Distinct IDs retained for 48 h | Up to 34.56 billion keys. Measure encoded and indexed state, checkpoint change rate, compaction, restore bandwidth and temporary headroom. Even 200 bytes per key would represent about 6.9 TB before overhead. |
| 0.1% seed occurrences relative to payments | 200 analyses/s. A seed can create 5 summaries and 24 targets, up to 5,800 active built-in outputs/s in this example. Multiple relays per transfer can produce an even higher ratio. |
| Per graph worker, when enabled | 8 seeds divided across two algorithms per cycle, then 2 s delay. Even ignoring work, at most 4/s total and 2/s for one type. With 200/s incoming, at least 11,760 additional seeds per minute wait. Demo delay is 1 s. Neither setting measures actual capacity. |
| Default connectivity and motif limits | 16 × 4,096 vertex slots per epoch across shards, with repeated vertices possible. A hub with 64 matching inputs and 64 outputs can produce 4,096 candidate pairs. Adding partitions alone cannot fix a single hot key or missing cross-shard connectivity. |

Select parallelism from **measured** sustainable throughput per worker at the required p99. For example, at 5,000 events/s per task and a target utilization of 65%, 200,000 / (5,000 × 0.65) rounds up to 62 tasks. Verify source partition count, active slots, data skew, restart capacity and the slowest database path. With a 10-minute outage at 200,000/s, 120 million inputs accumulate. Draining in 20 minutes during normal intake requires 300,000/s total sustained processing, with comparable surplus at every amplified stage.

Use a bounded pool and admission control per database workload. Partition and compress retained history after measuring index maintenance, pruning and redo. Use stable current-row keys and time-based archival partitions. Scale readers separately from writers and validate replica staleness. For an Oracle HA deployment evaluate supported clustered service and standby options against failure domains, licensed features and recovery objectives. Validate JDBC reconnection, standbys and restore procedures on the chosen topology. The local Free image establishes SQL compatibility only.

## Delivery sequence and release gates

| Priority | Deliverable | Demonstration required before promotion |
| --- | --- | --- |
| P0, correctness | Source inventory, receipt ledger, retained input and signal archives, coverage exceptions, range auditor, authorized evidence access | Every valid committed revision in a frozen range matches. No unresolved payload conflicts. All invalid and late inputs have a disposition. Duplicate delivery creates no additional case. |
| P1, capacity | Shared recovery state, separate hot branches, staged bulk writes, lag monitoring, fenced graph work and outbox | Stable backlog and bounded oldest item by partition and algorithm across normal, hot-key and window-close peaks. Verify detector recall against exact reference results. |
| P2, continuity | Cross-failure-domain replication, restore drills, correction replay, controlled schema evolution, encrypted transport and audited recovery access | Prove agreed recovery time and acceptable data loss with a whole-zone outage, service failover and isolated archive restore. Reconcile again after recovery. |

**Suggested qualification run.** Exercise 10k, 50k, 100k and 200k/s with real event-size distributions and a 300k/s burst. Run an hour at peak, then a soak spanning 24-hour and 48-hour expiry. Include equal timestamps, mixed currencies, skewed merchants, delayed versions, invalid inputs, joint ownership transfers and withdrawals. Measure p50/p95/p99 separately from producer send to committed online output, pane end to result, seed to projected graph revision and source receipt to visible customer profile. Use synchronized clocks and distinguish replay event age from processing time. Record denominator, missing cases, cap rate, false positives and provisional observations alongside latency. The lab generator's 100,000/s target ceiling and million-record limit require an external load driver for this test.

**Fault injection.** Interrupt a checkpoint, restart a task manager, isolate a broker, stop Oracle mid-batch, force a rebalance between DB and offset commits, restart the relay after acknowledgement, withhold an edge past the settle delay and replay a correction after TTL. Verify checkpoint recovery, occurrence IDs, quarantine, withdrawals, duplicate suppression and exact position coverage. Require zero unexplained losses. Set explicit time budgets with the business owner before release.

**Observe continuously.** Extend [existing alerts](../../ops/prometheus-rules.yml) with verification cursor age, oldest unreconciled signal, partition retention headroom, last completed checkpoint, watermark skew, per-subtask load, dropped state, profile staleness, oldest pending seed and unpublished outbox age. Current projection lag and connected gauges are diagnostic. Green readiness and a completed demo checklist do not establish completeness. Maintain tested runbooks for pausing traffic, archive recovery, rebuilding projections and reopening after verification.
