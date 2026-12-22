# 2. Process view

[Architecture index](README.md) · [Logical view](logical.md) · [Physical view](physical.md) · [Scenarios](scenarios.md)

The online transaction job, feature assembly job, Spring Kafka projection, graph worker, and HTTP server make progress independently. Kafka partitions and Flink key groups divide streaming work. Oracle transactions define durable projection and outbox work. The commit and acknowledgment boundaries explain when a result becomes visible and which failures can cause it to be delivered again.

## Kafka interfaces

| Default topic | Record key | Produced by | Consumed by |
| --- | --- | --- | --- |
| `transactions.raw.v1` | `transactionId` recommended at ingress | External producer | Online Flink job |
| `transactions.canonical.v1` | `transactionId` | Online job | Oracle transaction projection |
| `transactions.rejected.v1` | Source `topic:partition:offset` | Online job | Operational triage |
| `graph.edges.v1` | `edgeId` | Online job | Oracle edge and vertex projection |
| `signals.online.v1` | `signalId` | Online job | Oracle signal projection, feature job, evaluators |
| `signals.graph.v1` | `signalId` | Spring outbox publisher | Oracle signal projection, feature job, evaluators |
| `signals.features.v1` | `subjectId` | Feature job | Feature consumers |
| `projection.rejected.v1` | Source `topic:partition:offset` | Spring projection | Operational triage |

The feature topic uses compaction and deletion under the provisioned policy. The two rejection interfaces carry source positions and reasons so that authorized operators can locate the source record. The Spring rejection topic can be overridden. [Topic contracts](classes-contracts.md) · [Kafka topic provisioning](../../ops/create-topics.sh)

## Online transaction processing

1. **Decode and assign time.** `KafkaTransactionReader` validates the JSON and typed identifiers, captures the Kafka position, and extracts the transaction's business timestamp. The source uses committed offsets with earliest fallback, reads committed records, and assigns bounded-out-of-orderness watermarks. The application defaults are a two-second delay and 15-second source idleness timeout. An active partition with slow event-time progress can hold back downstream watermarks.
2. **Resolve transaction lifecycle.** Flink repartitions valid input by transaction ID. An equal or lower revision within retained lifecycle state is counted and ignored. A higher revision replaces the last retained revision, emits a canonical record, and updates or deactivates typed edges according to the old and new posting states. The state TTL defaults to 48 hours and refreshes on writes.
3. **Choose the online history.** A new revision with event time at or before the current watermark reaches canonical and edge handling and also emits `PAST_ONLINE_WATERMARK`. It skips the detectors. A timely revision reaches the detector branches. The first timely `POSTED` revision contributes a posting observation under the retained state. The temporal detector also accepts eligible declines. Corrections can change Oracle's graph while prior online observations remain available as historical evidence.
4. **Route by detector key.** Star aggregation keys by subject, role and currency. Adjacency and temporal sequences key by sender. Motifs first route by middle account, then use endpoint and currency keys for cycles, and source and currency keys for two-hop sketches. Connectivity keys by epoch and shard. These Flink shuffles run independently of Kafka's record partitioning. High traffic through a single key still concentrates that key's work on one task.
5. **Publish on checkpoint.** The job unions side outputs and detector output before a single dynamic-topic Kafka sink. Flink checkpoints source positions and RocksDB operator state and commits sink transactions with the checkpoints. Records become visible to `read_committed` consumers at that boundary. Detector timers can add separate event-time delay, such as waiting for a pane to close. Cross-topic consumers can still observe different arrival orders.

The application defaults to a one-second checkpoint interval, 60-second timeout, and five-minute Kafka transaction timeout. Broker allowance, healthy checkpoints, and isolated producer transaction prefixes are necessary for the configured delivery guarantee. [Online topology](../../signal-flink/src/main/java/io/bankstream/flink/SignalPipeline.java) · [Runtime options](../../signal-flink/src/main/java/io/bankstream/flink/FlinkOptions.java) · [Flink Kafka delivery semantics](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/)

## Oracle projection and graph work

The Spring projection starts a separate Kafka consumer group for each role. Each worker owns a consumer and handles one poll at a time. Within a poll it decodes records, writes the valid records in one Oracle transaction for that topic, waits for acknowledgment of any quarantine publications, and then commits Kafka offsets. Topic-specific groups spread work across partitions and advance independently. A failed operation causes the consumer to reconnect with exponential backoff from one to 30 seconds. JDBC pools and worker counts bound concurrent database use. [Projection workers](../../signal-service/src/main/java/io/bankstream/service/KafkaProjection.java) · [Projection storage](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java)

```mermaid
sequenceDiagram
    participant K as Kafka
    participant P as Spring projection
    participant O as Oracle
    participant W as Graph worker
    K->>P: Committed canonical, edge and signal records in separate groups
    P->>O: Commit one partition slice, its journal and cursor
    P->>K: Acknowledge rejects, then commit source offsets
    W->>O: Lease outbox rows and claim eligible seeds
    W->>O: Check edge barrier, then sample at seed cutoff
    W->>O: Lock and recheck seed revision, stage results and mark work
    W->>K: Publish staged graph observation by signal ID
    K-->>W: Acknowledge publication
    W->>O: Mark that outbox revision published
    K->>P: Graph observation becomes a separate signal projection input
```

The graph worker's fixed-delay loop drains a bounded outbox batch before assessing seeds and defers assessment when that batch is full. By default it runs every two seconds and selects `FAN_IN` and `RAPID_RELAY` seed revisions after ten seconds of settling. It allocates a quota per configured algorithm. The settle interval is measured against Oracle signal-row update time and acts as a buffer for the independently consumed edge stream. After claiming work, each worker waits for the committed edge projection to cover a frozen vector of end offsets. Evaluators should interpret a finding against the sampled graph and the current edge lag.

For an active seed, graph analysis obtains a consistent read-only view. It follows active outgoing transfers and eligible associations in either direction, bounded by the seed's event-time cutoff, lookback, hop count, vertex cap, and per-vertex observation cap. Each configured detector receives the same sample. Analysis and staging use separate database transactions. A revision check under a seed row lock validates the work at staging time. That transaction records outputs and advances the seed work revision together. It stages inactive revisions for prior result IDs absent from the new output, including when a seed becomes inactive. After publication, the ordinary graph signal projection writes the results into Oracle's signal tables. Reassessment requires a new seed revision. [Worker settings and scheduling](classes-service.md) · [Graph sampling and calculations](classes-oracle.md)

## Feature assembly

`FeatureViewJob` consumes the two signal topics as an independent Flink deployment. It decodes payloads and repartitions by typed subject ID. It uses processing-time flush timers and consumes no event-time watermarks of its own. Within each family, a signal with the same ID replaces its predecessor only at a higher revision. An active signal with a different ID wins by newer event time, then by higher revision and lexicographically smaller ID on ties. A retraction for a different occurrence leaves the selected occurrence intact.

The default processing-time coalescing interval is 100 ms and per-entry retention is 24 hours. The job drops records larger than 16 KiB, holds up to 64 families per subject, and uses a 512 KiB budget for retained signal payloads. It selects active signals by descending event time, breaking ties by family, and sets `truncated` when the family or payload limit causes loss. A retraction of the selected occurrence leaves its family absent from the output until a qualifying update arrives. Oracle's read endpoint can select an older active occurrence from the stored rows.

The emitted `asOf` is the maximum event time of retained entries, including inactive ones. `emittedAt` comes from processing time. Use the individual signal timestamps and `retentionMillis` to assess freshness. The vector revision increases while its sequence state is retained. Processing-time expiry publishes a refreshed vector, including an empty one with the last known event time when all members expire. Apply per-signal freshness criteria during outages. [Feature operator and job](classes-flink.md#feature-job)

## Recovery and visibility

| Boundary or failure | Recovery behavior | What an observer can see |
| --- | --- | --- |
| Flink job fails before a Kafka transaction commits | Restore source positions, timers and keyed state from a successful checkpoint. Uncommitted sink messages stay invisible to committed readers. | A pause in committed output while the job recovers. |
| Oracle batch fails | Roll back the batch and leave source offsets available for retry. | Other projection groups can continue, so canonical, graph and signal freshness can differ. |
| Oracle batch commits before source offsets advance | Resume from the fenced Oracle next offset on reassignment. Store writes compare revisions and signal history is keyed by ID and revision. | Stable current state. Rejection metadata can be delivered again if it was published before the failed offset commit. |
| Graph analysis races a new seed revision | Staging checks the current seed row in a transaction. The new revision remains eligible for later work. | Signals from already committed work may be visible before the newer revision is assessed. |
| Kafka graph publication succeeds before the outbox mark commits | The next worker pass can send the same `(signalId, revision)` again. | Downstream consumers should apply revision-aware updates and honor `active=false`. |
| One feature job is slow or recovering | Its offsets and state are separate from online detection and Oracle projection. | Individual observations can be current while the compacted feature view is stale. |

Kafka partition order, Oracle revision checks, and Flink checkpoint guarantees each have their own scope. End-to-end readers observe an eventually consistent projection and should use the observation ID, revision, effective timestamp, and coverage indicators together.

## Runtime observation

| Question | Inspect | How to interpret it |
| --- | --- | --- |
| Is ingestion keeping up? | Raw Kafka partition lag, Flink backpressure, per-subtask throughput and checkpoint completion | High checkpoint duration can delay committed publication. A hot subtask can stall branches even while average throughput looks healthy. |
| Why is a window absent? | Watermark progress, `invalid_transactions`, `duplicate_or_stale_revisions`, `late_transactions`, and the rejection topic | A valid revision may contribute only canonical updates. A watermark that has yet to reach a timer keeps the window open. |
| Are Oracle reads current? | Per-topic projection lag, `bank.signals.projection.records` outcomes, projection batch duration, and `bank.signals.event.age` | Event age includes time since business activity. It can rise during historical replay even when individual database writes remain fast. |
| Is graph work following its seeds? | Seed staging, graph duration, outbox publishes, full batches and retries | Full outbox batches mean the worker is prioritizing delivery. Compare seed and edge lag to distinguish pending work from sparse sampled evidence. |
| Is feature output representative? | Both signal topic lags, malformed or oversized input counts, family-budget counts, and per-vector truncation | The vector is a bounded convenience view. Individual signal topics and Oracle history supply richer evidence. |

Flink exposes job state, checkpoint and operator metrics through its cluster UI and REST API. Spring publishes health and metrics through Actuator with JSON service logs. Spring readiness combines the application readiness state and the Oracle database indicator. Kafka and graph progress have their own metrics. [Flink REST API](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/rest_api/) · [Spring settings](../../signal-service/src/main/resources/application.properties) · [Prometheus examples](../../ops/prometheus.yml)
