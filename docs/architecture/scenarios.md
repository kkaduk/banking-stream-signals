# +1. Architectural scenarios

[Architecture index](README.md) · [Logical view](logical.md) · [Process view](process.md) · [Development view](development.md) · [Physical view](physical.md)

These scenarios connect backend classes and runtime boundaries with the outcomes a producer, evaluator, investigator, or operator can observe. The expected results below assume the relevant backend roles are enabled and subjects have fresh, isolated IDs.

## S1. Posted transactions produce online evidence

**Actors and preconditions.** A producer supplies valid JSON revisions on `transactions.raw.v1`. The online Flink job runs with all built-in detectors, default thresholds, and healthy checkpoints. An evaluator reads committed signals.

1. Publish same-currency transfers `A → B → C → A` with strictly increasing times and comparable amounts inside one five-minute pane. Add transfers `D → B` and `E → B` in the same pane. Advance active partitions' watermark past the pane end.
2. `KafkaTransactionReader` decodes the transfers. `CanonicalLifecycle` forwards the first eligible posting of each ID and outputs stable transfer edges. `MotifDetector.RelayPaths` emits qualified `RAPID_RELAY` observations. `MotifDetector.CycleJoin` emits `CIRCULAR_TRANSFER_3` with ordered transfer evidence. `StarCounterDetector.Count` closes the pane and emits `FAN_IN` for `B` with at least three distinct inbound counterparties.
3. Follow the records in `signals.online.v1` after a successful checkpoint. Read the subject, scope and evidence IDs together. `FAN_IN` describes an aggregation, and the cycle describes a matched path. The same transaction IDs can appear in both when they contributed to both calculations.

The [backend smoke fixture](../../ops/smoke-events.sh) supplies this shape and repeats one revision. The [runbook](../../README.md#build-and-run) shows how to publish and read it on an isolated broker. Topology and algorithm assertions also run in the [test suite](development.md#verification-and-test-classes). [Detector types](classes-flink.md#online-detector-providers-and-operators)

## S2. Duplicate, late, and reversed revisions have distinct outcomes

**Actors and preconditions.** A producer corrects an existing transaction while the online job retains its keyed lifecycle state. The Oracle projection includes the canonical and edge topics.

1. Submit a valid posting and wait for its canonical and active edge records. Resubmit the same revision. The duplicate increments `duplicate_or_stale_revisions` and adds no new canonical, edge, or detector record.
2. Advance the watermark, then send a higher `REVERSED` revision whose business time is at or behind it. The canonical topic contains the reversal and the edge topic contains inactive revisions for relationships derived from the previous posting. The online rejection topic also records `PAST_ONLINE_WATERMARK`.
3. Once Oracle catches up, the inactive edges are excluded from current graph samples and neighborhood queries. Any previously emitted online observation remains historical evidence of activity seen before the correction. A graph retraction requires reassessment of a newer seed revision.

A late item in `transactions.rejected.v1` can therefore have valid canonical and graph side effects. Inspect its source position, canonical revision and edge `active` flag before interpreting a rejection count. End-to-end verification requires Kafka and Oracle. The embedded `LifecycleAndDetectorIT` covers the underlying lifecycle and detector operators. [Online processing](process.md#online-transaction-processing) · [Projection storage](classes-oracle.md#projection-and-lookup-methods)

## S3. A settled seed produces graph findings with replayable delivery

**Actors and preconditions.** Graph work is enabled. `KafkaProjection` has projected a `FAN_IN` or `RAPID_RELAY` signal and the relevant edges. To see the built-in graph families, the seed needs reachable neighbors within the graph budget. An inbound-only transfer into the seed can explain fan-in while providing no outgoing transfer traversal from that seed.

1. After the seed's settle period, `GraphWorker` asks `OracleSignalStore` for pending revisions. `OracleGraphAnalytics` takes a bounded snapshot of eligible active edges at the seed's cutoff and computes findings. Compare graph subjects, scores, evidence and coverage with that snapshot. For example, a landmark distance of two is a measured path within the retained sample. The distance is scoped to the seed and sampled edges.
2. The store locks and rechecks the seed row before atomically staging findings in `bs_graph_outbox` and marking that revision assessed. The worker publishes each output to `signals.graph.v1` and marks it published after Kafka acknowledgment. Oracle signal projection and feature assembly consume it separately.
3. If Kafka acknowledges a result immediately before a worker crash, the outbox row can still appear pending after restart. A second publication can carry the same `signalId` and `revision`. The evaluator applies the revision once. If a later revision of the same seed removes a previously produced graph finding, the store stages a higher-revision output with `active=false`.

Inspect both graph output and outbox state when testing a restart. Assess edge-group lag separately when findings are sparse, because edges and signals progress independently. Exercise retraction with a higher-revision seed supplied by a controlled test fixture. The built-in online detectors emit revision 1, and a raw transaction reversal changes the canonical and edge projections. [Graph computation](classes-oracle.md#built-in-computations) · [Service workers](classes-service.md#projection-and-graph-execution) · [Recovery boundaries](process.md#recovery-and-visibility)

## S4. An evaluator consumes a feature, and an investigator checks the evidence

**Actors and preconditions.** The independent feature job and Spring API are enabled. An evaluator consumes `signals.features.v1` and an investigator uses a typed subject ID.

1. After the signal arrives and a processing-time flush is checkpointed, the feature topic shows a vector keyed by the subject. Use its chosen families and the timestamp and scope of each contained signal. A vector's `asOf` is the maximum time in retained state, so older entries in the same vector can have materially different freshness.
2. Use `GET /api/v1/signals/{signalId}` to retrieve the latest stored revision and `GET /api/v1/entities/{subjectId}/signals` to discover current observation occurrences. Use the bounded neighborhood endpoint with `from` and `asOf` to inspect currently retained active edge observations within that interval. When `limitReached` is true the returned count reached the requested limit, so use a narrower window or inspect the underlying projection before drawing completeness conclusions.
3. Retract the selected signal with a higher revision of the same ID. The next feature update omits that family if no other eligible update replaces it. The Oracle `/features` response can select an older active occurrence. Their visible update times can also differ because each reads Kafka with its own progress.

A missing signal ID yields HTTP 404. Oracle unavailability during a read yields HTTP 503. Invalid tokens, limits, or window sizes yield HTTP 400. [Feature selection](process.md#feature-assembly) · [Read contract](../openapi.yaml)

## S5. A processing interruption isolates backlog and restores state

**Actors and preconditions.** An operator has ongoing traffic, access to Kafka lag and Flink checkpoint telemetry, and a recoverable checkpoint store for each job.

1. During an online job interruption, follow raw topic lag and checkpoint state. Committed output remains readable while unfinished sink transactions are invisible to committed readers. Restore the job from recoverable state and compare the resumed watermark and new observations with the input history.
2. During a separate Oracle projection interruption, the online job and feature reading of online signals can continue. Observe per-topic lag, retries, and written/duplicate metrics. Once service resumes, any already committed batches that are replayed converge under the same Oracle revision keys. A usable HTTP endpoint can still show stale projections until catch-up.
3. Under load, compare Kafka partitions and Flink subtasks to find skew, then compare the seven Oracle topic groups and outbox progress. Check event-time lag, wall-clock publication delay, and whether caps or timeouts changed coverage. Record each separately so checkpoint delay, delayed window finality and downstream catch-up are visible.

This scenario needs a deployed backend to exercise actual checkpoint recovery, Kafka isolation, Oracle reconnect behavior and load limits. [Physical placement and sizing](physical.md#production-deployment-boundaries) · [Telemetry and interpretation](process.md#runtime-observation)

## S6. A maintainer adds a detector using the existing pipeline

**Actor and preconditions.** A maintainer has a detector with typed subjects, stable observation identity, bounded state or work, and evidence semantics.

1. For a streaming detector, implement `SignalDetector`, register it and set stable Flink operator UIDs. Build the shaded artifact, select the provider in an isolated job and verify its event-time and checkpoint behavior. For an Oracle detector, implement `WarmGraphDetector`, register it on the service classpath and exercise it against a known `GraphSample`.
2. Use a valid standard signal envelope with a stable algorithm/version identity. Verify the resulting Kafka output, independent Oracle projection and feature family. For graph output, verify the revision and retraction on reassessment of the same seed ID.
3. Measure state size or sample cost under the intended load before enabling the detector broadly. Downstream evaluation logic can adopt the new observation independently using its published algorithm, scope, revision and evidence.

[Build and extension points](development.md#change-an-extension-point) · [Flink detector interface](../../signal-flink/src/main/java/io/bankstream/flink/SignalDetector.java) · [Oracle detector interface](../../signal-oracle/src/main/java/io/bankstream/oracle/WarmGraphDetector.java)
