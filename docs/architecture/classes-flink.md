# Flink class catalog

This annex to the [logical view](logical.md) covers the 37 named production Java types in `signal-flink`, including nested operator classes, state carriers, the provider interface, and internal helpers. Each enclosing type links to the source file for its nested types. The [process view](process.md) follows the records across Kafka, Flink, and the downstream services. The two jobs described here share an artifact and run independently.

## Operator relationships

```mermaid
flowchart LR
    RAW["transactions.raw.v1"] --> Reader["KafkaTransactionReader"]
    Reader -->|"KafkaInput keyed by transaction ID or reject position"| Lifecycle["CanonicalLifecycle"]
    Lifecycle -->|"ResolvedTransaction"| Providers["Selected SignalDetector providers"]
    Lifecycle -->|"KafkaEvent side output"| TxSink["SignalPipeline Kafka sink"]
    Providers -->|"KafkaEvent observations"| TxSink
    TxSink --> Canonical["transactions.canonical.v1"]
    TxSink --> Edges["graph.edges.v1"]
    TxSink --> Rejected["transactions.rejected.v1"]
    TxSink --> Online["signals.online.v1"]
    Online --> Decode["FeatureView.Decode"]
    Graph["signals.graph.v1"] --> Decode
    Decode -->|"Update keyed by subject ID"| View["FeatureView"]
    View -->|"Update with FeatureVector JSON"| FeatureTopic["signals.features.v1"]
```

The online providers implement the same attachment contract. Each is responsible for filtering eligible input, choosing its own partitioning key and output identity, and reporting the limits of its evidence. Kafka carries the resulting observations by signal ID. Scopes distinguish families such as one-hop versus two-hop neighborhood sketches, and different Union-Find epochs and shards. The feature job uses the algorithm and any scope to select the latest observation within each family.

```mermaid
classDiagram
    class SignalDetector {
        <<interface>>
        name() String
        attach(canonical, options) DataStream
    }
    SignalPipeline ..> KafkaTransactionReader : configures source
    SignalPipeline ..> FlinkOptions : parses
    SignalPipeline ..> CanonicalLifecycle : installs
    SignalPipeline ..> SignalDetector : loads with ServiceLoader
    KafkaTransactionReader ..> KafkaInput : produces
    KafkaInput o-- ResolvedTransaction : valid payload
    CanonicalLifecycle ..> LifecycleState : checkpoints
    LifecycleState o-- ResolvedTransaction : latest revision
    CanonicalLifecycle ..> KafkaEvent : serializes side outputs
    SignalDetector ..> ResolvedTransaction : accepts
    SignalDetector ..> KafkaEvent : emits
    SignalDetector <|.. AdjacencyDetector
    SignalDetector <|.. BucketedUnionFindDetector
    SignalDetector <|.. MotifDetector
    SignalDetector <|.. StarCounterDetector
    SignalDetector <|.. TemporalCepDetector
    SignalOutput ..> StableIds : computes identity
    SignalOutput ..> KafkaEvent : builds
    FeatureViewJob ..> FlinkOptions : parses
    FeatureViewJob ..> FeatureView : installs
    FeatureView ..> Update : retains and emits
```

## Job assembly, canonicalization, and internal transport

| Type | Responsibility and relationships |
| --- | --- |
| [`SignalPipeline`](../../signal-flink/src/main/java/io/bankstream/flink/SignalPipeline.java) | Entry point for `bankstream-transaction-signals`. Configures incremental embedded RocksDB, exactly-once checkpointing with externalized retention on cancel, and a `read_committed` Kafka source using committed offsets with an earliest fallback. Installs `KafkaTransactionReader` and `CanonicalLifecycle`, loads and sorts selected `SignalDetector` instances, and unions their output with the lifecycle side output. The sink routes by `KafkaEvent.topic`, encodes keys and values in UTF-8, and uses Kafka transactions. This job accepts the `none` and `gzip` producer compression settings. |
| [`FlinkOptions`](../../signal-flink/src/main/java/io/bankstream/flink/FlinkOptions.java) | Configuration record shared by both entry points and read by providers at graph assembly time. Resolves CLI flags before environment values and defaults. Parses the provider selection, checkpoint and watermark settings, parallelism, detector limits, and pass-through Kafka properties from `--kafka.*`. Validates positive numerical settings and requires the Kafka transaction timeout to exceed the checkpoint interval plus checkpoint timeout. |
| [`KafkaTransactionReader`](../../signal-flink/src/main/java/io/bankstream/flink/KafkaTransactionReader.java) | Kafka source deserialization adapter. Reads UTF-8 JSON into the shared `TransactionEvent` contract and wraps valid data as a `ResolvedTransaction` in `KafkaInput`. Emits a reject envelope for null data, invalid JSON or fields, event time at or above `253402300800000` epoch milliseconds, or event time more than five minutes ahead of a positive Kafka record timestamp. Includes the source position for either outcome and declares `TypeInformation.of(KafkaInput.class)`. |
| [`KafkaInput`](../../signal-flink/src/main/java/io/bankstream/flink/model/KafkaInput.java) | Internal envelope carrying either a `ResolvedTransaction` or an error reason plus the Kafka source position. `SignalPipeline` partitions valid envelopes by transaction ID and invalid envelopes by source position. `CanonicalLifecycle` handles both shapes. |
| [`ResolvedTransaction`](../../signal-flink/src/main/java/io/bankstream/flink/model/ResolvedTransaction.java) | Operator carrier initialized from a `TransactionEvent`. Exposes typed account keys and POSTED status. `CanonicalLifecycle` sets the internal `firstPosted` flag before invoking detector branches. `original()` reconstructs the Kafka contract using only its public fields. |
| [`CanonicalLifecycle`](../../signal-flink/src/main/java/io/bankstream/flink/CanonicalLifecycle.java) | Transaction-keyed process function. Retains the latest revision, drops duplicate or lower revisions, and emits accepted revisions to the canonical topic. It publishes active transfer and optional device, card, IP, and merchant association edges for POSTED revisions and emits inactive updates for relationships removed by a revision. Edge IDs use `StableIds` with transaction ID and relationship type, so the latest revision of a relationship replaces earlier endpoints. Invalid and late records produce rejection events. An accepted revision at or behind the current watermark reaches canonical and graph output, while online operators receive only accepted revisions ahead of the watermark. |
| `CanonicalLifecycle.LifecycleState` | `ValueState` payload holding the latest `ResolvedTransaction` and a flag indicating that an online POSTED observation has already been accepted for the transaction. The canonical operator uses both fields to make revision acceptance and first-posting decisions within its retention period. |
| [`SignalDetector`](../../signal-flink/src/main/java/io/bankstream/flink/SignalDetector.java) | Provider SPI. `name()` provides the selection key and `attach(canonical, options)` returns a `DataStream<KafkaEvent>`. The job discovers providers with Java `ServiceLoader` using [the module service descriptor](../../signal-flink/src/main/resources/META-INF/services/io.bankstream.flink.SignalDetector). Provider names must be unique and each operator needs a stable UID for state restoration. A blank selection enables all registered providers. |
| [`SignalOutput`](../../signal-flink/src/main/java/io/bankstream/flink/SignalOutput.java) | Shared output factory called by all online detector branches. Builds an active revision-1 `Signal` with features, evidence, coverage flag and optional scope. It creates a stable ID from the algorithm version, subject, and algorithm-specific observation identity. It serializes the signal with the shared `Json` codec and wraps it as a `KafkaEvent` for `signals.online.v1`. |
| [`StableIds`](../../signal-flink/src/main/java/io/bankstream/flink/StableIds.java) | Deterministic SHA-256 utility using length-prefixed UTF-8 inputs and thread-local digest instances. Used for graph edge and online signal IDs, composite keys in the star and motif branches, motif path buffer keys, and stable sketch hashing. |
| [`KafkaEvent`](../../signal-flink/src/main/java/io/bankstream/flink/model/KafkaEvent.java) | Internal string carrier containing Kafka topic, key, and serialized JSON value. `SignalOutput` and the lifecycle side output produce it. `SignalPipeline` unwraps it at the sink boundary. |

`SignalPipeline` wraps its bounded-out-of-orderness watermark generator with an anonymous `WatermarkGenerator` implementation that forwards valid timestamps and periodic callbacks. An invalid envelope receives placeholder timestamp zero and does not advance the delegate. `CanonicalLifecycle.OUTPUT` uses an anonymous typed `OutputTag<KafkaEvent>` to identify the canonical, graph edge, and rejection side output.

## Online detector providers and operators

| Type | Responsibility and relationships |
| --- | --- |
| [`AdjacencyDetector`](../../signal-flink/src/main/java/io/bankstream/flink/detector/AdjacencyDetector.java) | Provider `adjacency`. Routes first POSTED observations by typed sender account to `Neighbors` and supplies the configured degree limit. |
| `AdjacencyDetector.Neighbors` | Tracks each retained outgoing neighbor and its latest event time over a rolling 24-hour horizon. On overflow, evicts the oldest timestamp with an account-key tie break and tracks how long coverage is incomplete. Schedules cleanup at minute boundaries and emits `BOUNDED_ADJACENCY` when a newly observed counterparty remains in the retained set. The signal supports evaluation of changing counterparties with a bounded degree measurement. |
| `AdjacencyDetector.Neighborhood` | Private record returned from `Neighbors.prune` with retained degree and oldest retained timestamp. `Neighbors` uses it for the signal feature and to schedule the next timer. The record is local to the current call. |
| [`TemporalCepDetector`](../../signal-flink/src/main/java/io/bankstream/flink/detector/TemporalCepDetector.java) | Provider `temporal-cep`. Routes declined events and first online POSTED observations by sender to `DeclineThenPost`. |
| `TemporalCepDetector.DeclineThenPost` | Implements the sequence with keyed state and event-time timers. Batches pending events by timestamp, breaks ties by transaction ID, and retains the most recent decline. The first matched posting strictly later than the decline and within five minutes consumes it and emits `TEMPORAL_CEP` with the two IDs and elapsed time. The pending-event limit bounds state, and later matches can carry incomplete coverage after drops. |
| [`BucketedUnionFindDetector`](../../signal-flink/src/main/java/io/bankstream/flink/detector/BucketedUnionFindDetector.java) | Provider `bucketed-union-find`. Projects each first POSTED non-self transfer into one-hour and 24-hour `EpochEdge` observations. Assigns both copies to a shard by the receiver account hash and partitions by epoch and shard before calling `LocalForest`. |
| `BucketedUnionFindDetector.EpochEdge` | Carrier for typed endpoints, transaction ID, event time, epoch duration, aligned end, and receiver shard. Its grouping key identifies the independent forest. The window end drives forest expiry. |
| `BucketedUnionFindDetector.LocalForest` | Owns one disjoint-set forest per key. Uses path shortening, union by size, and a deterministic root tie break. Caps admitted vertices and clears the forest at epoch end. Emits `TIME_BUCKETED_UNION_FIND` at the first qualifying fragment of size three or more and when a qualifying merge reaches a higher power-of-two band than either input component. Downstream sees the size and window of a local fragment. Multiple shards or exhausted vertex capacity set the coverage flag. |
| [`DistinctSketch`](../../signal-flink/src/main/java/io/bankstream/flink/detector/DistinctSketch.java) | Package-private cardinality helper called by `StarCounterDetector.Count` and `MotifDetector.TwoHopSketch`. Updates supplied HyperLogLog-style byte registers using a stable 64-bit hash and estimates distinct members using a harmonic sum with small-range correction. The state payload belongs to the calling operator. |
| [`StarCounterDetector`](../../signal-flink/src/main/java/io/bankstream/flink/detector/StarCounterDetector.java) | Provider `star-counters`. Projects each first POSTED transaction into incoming and outgoing account facts and one fact for each populated card, device, IP, or merchant. Groups the `EntityFact` instances by subject, role and currency before invoking `Count`. |
| `StarCounterDetector.EntityFact` | Carrier for transaction ID, subject, role, counterparty, event time, currency, and amount. For identifier associations the identifier is the subject and the sending account is the counterparty. Its fields supply the grouping and aggregation inputs. |
| `StarCounterDetector.Pane` | State payload for a five-minute bucket. Holds subject, role, currency, count and amount sum, bounded exact counterparties, sketch registers, bounded evidence IDs, and a distinct-counter overflow flag. `Count` updates it on each observation and removes it when emitting at pane close. |
| `StarCounterDetector.Count` | Aggregates into event-time-aligned five-minute panes and emits at the pane-end watermark. Counts at or above the threshold yield `VELOCITY`. Sufficient distinct counterparties yield `FAN_IN`, `FAN_OUT`, or `SHARED_IDENTIFIER` according to role, together with a one-hop `NEIGHBORHOOD_SKETCH` scoped by role and currency. Uses a bounded exact set and `DistinctSketch` for cardinality and retains up to eight evidence IDs in lexical order. The coverage flag indicates distinct-set overflow or an incomplete evidence list. |
| [`MotifDetector`](../../signal-flink/src/main/java/io/bankstream/flink/detector/MotifDetector.java) | Provider `transfer-motifs`. Maps first POSTED non-self transfers to `Leg` and routes them into `RelayPaths`. Produces `RAPID_RELAY` directly from qualified paths of at most ten minutes, joins paths with original legs through `CycleJoin`, and sends the same paths to `TwoHopSketch`. Unions those three outputs. |
| `MotifDetector.Leg` | Transfer carrier with ID, typed source and target, event time, currency, and amount. Implements `MotifDetector.Timed`. Pairs of routing copies represent arrivals at and departures from the middle account. Original legs also supply candidate closing transfers to `CycleJoin`. |
| `MotifDetector.Path` | Two-leg carrier produced by `RelayPaths`, with evidence IDs and the inherited coverage flag. Implements `MotifDetector.Timed` using the first leg's time for bounded retention. Its endpoint-and-currency key matches reversed closing legs in `CycleJoin` and both legs supply inputs to the two-hop sketch. |
| `MotifDetector.Timed` | Private timestamp interface implemented by `Leg` and `Path`. Allows the same `Buffer` helper to retain, prune, and order either carrier based on `time()`. |
| `MotifDetector.PathSketch` | State payload that `TwoHopSketch` retains per pane. Holds source account, currency, 128 registers, one two-transaction evidence path and a flag for inherited incomplete coverage. |
| `MotifDetector.TwoHopSketch` | Groups qualified paths by source and currency, then aggregates distinct targets into five-minute panes based on the second leg's time. At the pane-end watermark it emits `NEIGHBORHOOD_SKETCH` at or above the configured threshold with a `TWO_HOP_RELAY:<currency>` scope, approximate cardinality, error estimate, and path evidence. |
| `MotifDetector.Buffer<T extends Timed>` | Shared helper for bounded keyed maps of legs or paths. Operates on each caller-named descriptor with a concrete payload type, an overflow-until value and an eviction counter. Prunes against the current watermark on insertion and on timer callbacks. At capacity, it compares the incoming value with the retained values and removes or discards the oldest, using the key for ties. It exposes incomplete coverage to `RelayPaths` and `CycleJoin`. |
| `MotifDetector.RelayPaths` | Middle-account-keyed operator. Joins incoming and outgoing `Leg` buffers if the two legs have strictly increasing timestamps within one hour, the same currency, distinct outer endpoints, and amount similarity of at least 0.65. Propagates buffer truncation to `Path` and schedules watermark-driven cleanup. |
| `MotifDetector.CycleJoin` | Two-input operator that joins `Path` and reverse `Leg` on endpoints and currency. Buffers both inputs to handle arrival order. Emits `CIRCULAR_TRANSFER_3` for a strictly later closing leg within one hour of the first leg, with closing-to-first amount similarity of at least 0.65. Downstream receives three transaction IDs, duration, similarity and coverage flag as evidence for the cycle. |

```mermaid
classDiagram
    AdjacencyDetector ..> Neighbors : installs
    Neighbors ..> Neighborhood : pruning result
    BucketedUnionFindDetector ..> EpochEdge : projects
    BucketedUnionFindDetector ..> LocalForest : installs
    LocalForest ..> EpochEdge : consumes
    StarCounterDetector ..> EntityFact : projects
    StarCounterDetector ..> Count : installs
    Count ..> EntityFact : consumes
    Count ..> Pane : retains
    Count ..> DistinctSketch : estimates
    TemporalCepDetector ..> DeclineThenPost : installs
    MotifDetector ..> RelayPaths : installs
    MotifDetector ..> CycleJoin : installs
    MotifDetector ..> TwoHopSketch : installs
    class Timed {
        <<interface>>
        time() long
    }
    Timed <|.. Leg
    Timed <|.. Path
    Path *-- Leg : first and second
    Buffer ..> Timed : expiry
    RelayPaths ..> Buffer : incoming and outgoing legs
    RelayPaths ..> Path : produces
    CycleJoin ..> Buffer : paths and closing legs
    TwoHopSketch ..> Path : consumes
    TwoHopSketch ..> PathSketch : retains
    TwoHopSketch ..> DistinctSketch : estimates
```

## Feature job

| Type | Responsibility and relationships |
| --- | --- |
| [`FeatureViewJob`](../../signal-flink/src/main/java/io/bankstream/flink/view/FeatureViewJob.java) | Entry point for `bankstream-feature-view`. Configures incremental embedded RocksDB and exactly-once checkpointing with externalized retention on cancel. Reads committed records from `signals.online.v1` and `signals.graph.v1` with no watermarks, separate consumer group and producer prefix suffixes (`-features`), and committed offsets with an earliest fallback. It decodes values using `SimpleStringSchema` and `FeatureView.Decode`, keys by subject ID, then publishes `FeatureView` output to `signals.features.v1` with an exactly-once Kafka sink. |
| [`FeatureView`](../../signal-flink/src/main/java/io/bankstream/flink/view/FeatureView.java) | Subject-keyed materializer for the latest observation by algorithm family. For the same signal ID, accepts only greater revisions. A different active signal can replace the existing observation by greater event time, then greater signal ID on a tie. A retraction for another occurrence leaves the selected observation in place. Flushes coalesce by processing-time timer. Emits a `FeatureVector` containing eligible active families with newest events considered first, a sequence monotonic within retained state, and an `asOf` equal to the latest retained observation time across active and inactive entries. The feature vector reports truncation after hitting the family limit or assembled signal byte budget. |
| `FeatureView.Decode` | Rich flat-map installed by `FeatureViewJob`. Validates incoming `Signal` JSON and counts malformed and oversized payloads separately. Emits `Update` instances for records within the 16 KiB UTF-8 limit. |
| `FeatureView.Update` | Internal carrier used at both boundaries of `FeatureView`. Inbound instances hold subject, family, signal ID, event time, revision, activity, original JSON and its UTF-8 byte length. Outbound instances carry subject and serialized `FeatureVector` for the Kafka sink. |

## State and recovery contracts

The tables below give the descriptors declared by the operators. A descriptor declared with a Java class uses Flink type extraction for that class. Operators use named state and UIDs to associate state with the same operator during recovery. The plain carriers have public fields and an empty constructor for Flink; they are internal representations, and the Kafka payloads follow the shared JSON contracts.

| State owner | Declared state shape | Lifetime and limit |
| --- | --- | --- |
| `CanonicalLifecycle` | Value `current-revision` of `LifecycleState`. | Processing-time TTL defaults to 48 hours, refreshed on create or write. Expired entries are hidden, and the RocksDB compaction filter queries current time every 1,000 processed entries. |
| `AdjacencyDetector.Neighbors` | Map `neighbors` from `String` to `Long`. Values `high-time`, `truncation-until` and `next-cleanup` of `Long`. | Watermark-driven cleanup at minute boundaries for the 24-hour age limit. The degree cap defaults to 128 per sender. |
| `TemporalCepDetector.DeclineThenPost` | Map `event-time-timestamp-batches` explicitly declares `Types.LONG` and `Types.LIST(Types.POJO(ResolvedTransaction.class))`. Values `last-decline` of `ResolvedTransaction`, `pending-size` of `Integer`, and `coverage-incomplete-until` of `Long`. | Batches drain at their timestamp. The last decline expires after five minutes. Pending capacity defaults to 64 per sender, sharing the motif limit setting. |
| `BucketedUnionFindDetector.LocalForest` | Map `parent` from `String` to `String`, map `component-size` from `String` to `Integer`, value `vertices` of `Integer`, and value `vertex-cap-reached` of `Boolean`. | Event-time epoch-end timer clears the state. Defaults to 16 shards with up to 4,096 vertices per epoch and shard. |
| `StarCounterDetector.Count` | Map `panes` from `Long` to `Pane`, which contains byte registers and arrays of counterparties and evidence IDs. | Five-minute pane-end timer emits and removes the entry. The exact distinct limit is the larger of the fan threshold and the adjacency limit. Evidence is capped at eight IDs and the sketch uses 128 registers. |
| `MotifDetector.RelayPaths` | `Buffer<Leg>` maps `incoming_legs` and `outgoing_legs` from `String` to `Leg`, each with a `Long` value using the map name plus `-overflow-until`. | Separate capacity per direction, 64 by default. Cleanup timers expire legs on minute boundaries after the matching horizon. |
| `MotifDetector.CycleJoin` | `Buffer<Path>` map `paths` from `String` to `Path` and `Buffer<Leg>` map `closing_legs` from `String` to `Leg`, each with a `Long` value using the map name plus `-overflow-until`. | Separate capacity per input type, 64 by default. Cleanup uses the first path leg or the closing leg timestamp and the one-hour matching horizon. |
| `MotifDetector.TwoHopSketch` | Map `path-sketch-panes` from `Long` to `PathSketch`, which contains byte registers and evidence IDs. | Five-minute pane-end timer emits and removes the entry. The default distinct estimate threshold is three. |
| `FeatureView` | Map `latest-signal-by-family` from `String` to `Update`. Values `feature-flush` and `feature-sequence` of `Long`, and `feature-cap-hit` of `Boolean`. | The map, sequence and cap flag use processing-time TTL, default 24 hours. The pending flush timestamp clears on its timer, default 100 ms. Per subject the operator accepts 64 families and budgets 512 KiB for selected signal payloads. |

Key operator UIDs include `transactions-source-v1`, `canonical-lifecycle-v1`, `signals-and-edges-sink-v1`, `bounded-adjacency-v1`, `temporal-decline-to-post-v1`, `local-union-find-v1`, `star-counter-panes-v1`, `motif-paths-v1`, `motif-cycle-join-v1`, and `two-hop-neighborhood-v1`. The feature chain uses `feature-view-source-v1`, `feature-view-decode-v1`, `feature-view-v1`, and `feature-view-sink-v1`. The source UIDs, operator UIDs, descriptor names, state types, partitioning and retention choices deserve review when changing the topology or restoring a checkpoint.

Standalone pipeline defaults include one-second checkpoints, a 60-second checkpoint timeout, a five-minute Kafka transaction timeout, a two-second out-of-order allowance, a 15-second idle timeout, and a fan threshold of three. Detector state sized per key still grows with the number of active keys. Event-time cleanup and timer-triggered detections depend on watermark progress. The feature job uses processing time and flushes only when an accepted update or family limit triggers a timer.
