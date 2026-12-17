# Logical view class catalogue for `signal-contracts`

This Maven module owns the Java and JSON contracts shared by both Flink jobs, the Spring Boot service, and the Oracle adapter. Its seven production types live in `io.bankstream.contracts`. See the [logical view](logical.md) for module boundaries and the [process view](process.md) for delivery, ordering, and recovery semantics. [Module POM](../../signal-contracts/pom.xml)

```mermaid
classDiagram
    TransactionEvent ..> WireValues : validates
    GraphEdge ..> WireValues : validates
    Signal ..> WireValues : validates
    FeatureVector ..> WireValues : validates
    FeatureVector *-- "0..*" Signal : evidence families
    class Json {
        +read(value, target)
        +write(value)
    }
    class Topics {
        <<constants>>
    }
```

`Json` and `Topics` are independent utilities used by adapters. The records depend on the Java standard library and `WireValues`. Jackson is the JSON implementation dependency and is encapsulated by `Json` for explicit serialization at Kafka and Oracle boundaries. [Json.java](../../signal-contracts/src/main/java/io/bankstream/contracts/Json.java) · [Topics.java](../../signal-contracts/src/main/java/io/bankstream/contracts/Topics.java)

## `TransactionEvent`

An immutable transaction revision with `transactionId`, `revision`, `eventTime`, sender, receiver, amount in minor units, currency, status, and optional source-issued device, card, IP and merchant tokens. Each correction supplies the full replacement transaction under the same ID. The constructor requires a nonnegative revision and amount, a positive epoch-millisecond business timestamp, 128-character limits for identifiers, a three-letter uppercase currency code, and one of `AUTHORIZED`, `POSTED`, `DECLINED`, `CANCELLED`, or `REVERSED`. Currency validation checks syntax. [TransactionEvent.java](../../signal-contracts/src/main/java/io/bankstream/contracts/TransactionEvent.java)

`KafkaTransactionReader` deserializes this type from raw Kafka records and applies the additional source clock-skew policy. `ResolvedTransaction` gives Flink operators a state-friendly representation. `CanonicalLifecycle` resolves revision order and forwards the accepted revision. `KafkaProjection` reads the canonical stream and calls `OracleSignalStore.recordTransactions`, which stores the most recent revision per transaction ID. [KafkaTransactionReader.java](../../signal-flink/src/main/java/io/bankstream/flink/KafkaTransactionReader.java) · [ResolvedTransaction.java](../../signal-flink/src/main/java/io/bankstream/flink/model/ResolvedTransaction.java) · [CanonicalLifecycle.java](../../signal-flink/src/main/java/io/bankstream/flink/CanonicalLifecycle.java) · [KafkaProjection.java](../../signal-service/src/main/java/io/bankstream/service/KafkaProjection.java) · [OracleSignalStore.java](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java)

## `GraphEdge`

An immutable observation for one version of a stable edge occurrence. It has an edge ID, the originating transaction ID, revision, epoch-millisecond business time, source and target subject IDs, a relationship token, and an `active` flag. The constructor bounds the edge ID at 256 characters, transaction ID at 128, endpoint IDs at 160, and relationship at 64. `CanonicalLifecycle` constructs occurrence IDs from transaction ID and relationship type when projecting posted transfers and optional association edges. If a replacement removes an edge, `CanonicalLifecycle` publishes an inactive revision under the previous edge ID. [GraphEdge.java](../../signal-contracts/src/main/java/io/bankstream/contracts/GraphEdge.java) · [CanonicalLifecycle.java](../../signal-flink/src/main/java/io/bankstream/flink/CanonicalLifecycle.java)

`KafkaProjection` decodes observations and calls `OracleSignalStore.recordEdges`. The store keeps the greatest revision per edge ID and maps query rows back to `GraphEdge`. The warm graph wraps the edge in `GraphSample.Neighbor` to provide the traversal orientation, and the HTTP neighborhood includes the underlying `GraphEdge` values. [KafkaProjection.java](../../signal-service/src/main/java/io/bankstream/service/KafkaProjection.java) · [OracleSignalStore.java](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java) · [GraphSample.java](../../signal-oracle/src/main/java/io/bankstream/oracle/GraphSample.java) · [SignalQueryController.java](../../signal-service/src/main/java/io/bankstream/service/SignalQueryController.java)

## `Signal`

An immutable detector observation. `signalId` identifies the occurrence across revisions. `algorithm`, `subjectId`, and optional `scope` define its interpretation. `transactionId` optionally identifies the focal transaction. `eventTime` reflects business time. `features` contains numeric detector measurements, `evidence` carries supporting IDs, and `truncated` carries a detector-specific limits indicator. A higher revision with `active=false` withdraws a previous observation with the same ID. The constructor without `scope` supplies `null`. [Signal.java](../../signal-contracts/src/main/java/io/bankstream/contracts/Signal.java)

The constructor copies the feature map and evidence list. It accepts finite feature values, validates a 256-character signal ID, 160-character subject, 128-character optional transaction ID, 100-character algorithm, scope and feature names, and 256-character evidence IDs. Algorithm and scope exclude `/` because `FeatureView` uses that separator when forming the family key. [Signal.java](../../signal-contracts/src/main/java/io/bankstream/contracts/Signal.java) · [FeatureView.java](../../signal-flink/src/main/java/io/bankstream/flink/view/FeatureView.java)

`SignalOutput` creates each Flink detector observation at revision `1` under the detector's stable occurrence identity. `OracleGraphAnalytics` uses a seed-dependent graph occurrence identity and copies the seed revision. `GraphWorker` relays warm results from the outbox. `KafkaProjection` persists both signal streams as revisions in Oracle. `FeatureView` consumes both streams independently and derives a rolling feature vector from the latest eligible observation for each algorithm and scope. The service query methods return projected `Signal` records by ID or subject. [SignalOutput.java](../../signal-flink/src/main/java/io/bankstream/flink/SignalOutput.java) · [OracleGraphAnalytics.java](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java) · [GraphWorker.java](../../signal-service/src/main/java/io/bankstream/service/GraphWorker.java) · [KafkaProjection.java](../../signal-service/src/main/java/io/bankstream/service/KafkaProjection.java) · [FeatureView.java](../../signal-flink/src/main/java/io/bankstream/flink/view/FeatureView.java) · [SignalQueryController.java](../../signal-service/src/main/java/io/bankstream/service/SignalQueryController.java)

## `FeatureVector`

An immutable per-subject envelope emitted by the Flink feature-view job. It carries a subject-local revision, `asOf` business time, the emission timestamp `emittedAt`, the projection's `retentionMillis`, and a map from algorithm or `algorithm/scope` to selected `Signal`. The constructor bounds the subject ID at 160 characters, requires positive time and retention fields and a nonnegative revision, and copies the map. A vector's `asOf` is the maximum event time among retained family entries, including inactive entries. Consumers use each included signal's own `eventTime` to establish evidence freshness. The vector's `truncated` reports projection limits and each included signal carries its own detector flag. [FeatureVector.java](../../signal-contracts/src/main/java/io/bankstream/contracts/FeatureVector.java) · [FeatureView.java](../../signal-flink/src/main/java/io/bankstream/flink/view/FeatureView.java)

`FeatureView` owns selection, expiration and retraction behavior. `FeatureViewJob` writes the JSON projection to `signals.features.v1`, keyed by subject for compaction. The HTTP `/api/v1/entities/{subjectId}/features` endpoint uses the Oracle projection and returns `Signal` records directly. [FeatureView.java](../../signal-flink/src/main/java/io/bankstream/flink/view/FeatureView.java) · [FeatureViewJob.java](../../signal-flink/src/main/java/io/bankstream/flink/view/FeatureViewJob.java) · [SignalQueryController.java](../../signal-service/src/main/java/io/bankstream/service/SignalQueryController.java)

## `Json`

A final utility class with one shared Jackson `JsonMapper`. `read` accepts text and a Java target class, requires a decoded non-null value, checks duplicate object keys and trailing tokens, rejects null primitives, and disables Jackson scalar coercion. DTO constructors validate the decoded values. Errors propagate as sanitized `IllegalArgumentException` messages without banking payload fragments. `write` encodes a value to JSON or raises the same exception type on serialization failure. [Json.java](../../signal-contracts/src/main/java/io/bankstream/contracts/Json.java)

The raw Flink deserializer, Oracle Kafka projection, and feature-view job use `read`. Flink transaction and signal output, feature-view, projection rejections, and graph outbox publication use `write`. `OracleSignalStore` uses both methods for payloads and uses `write` to pass an embedding vector to Oracle. Spring MVC serializes its HTTP responses through Spring's configured converters. [Flink sources](../../signal-flink/src/main/java/io/bankstream/flink) · [Service sources](../../signal-service/src/main/java/io/bankstream/service) · [OracleSignalStore.java](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java)

## `Topics`

A final constants class for the principal versioned Kafka routes. Both Flink jobs and the service import the values. The SQL-backed feature endpoint and the projection's separately configurable rejection stream have their own contracts. [Topics.java](../../signal-contracts/src/main/java/io/bankstream/contracts/Topics.java) · [KafkaSettings.java](../../signal-service/src/main/java/io/bankstream/service/KafkaSettings.java)

| Constant | Kafka topic | Value and consumer |
| --- | --- | --- |
| `RAW` | `transactions.raw.v1` | `TransactionEvent` input to `SignalPipeline`. |
| `TRANSACTIONS` | `transactions.canonical.v1` | Accepted `TransactionEvent` revisions consumed by `KafkaProjection`. |
| `EDGES` | `graph.edges.v1` | `GraphEdge` revisions consumed by `KafkaProjection`. |
| `SIGNALS` | `signals.online.v1` | Flink `Signal` observations consumed by `KafkaProjection`, `FeatureViewJob` and downstream subscribers. |
| `GRAPH_SIGNALS` | `signals.graph.v1` | Warm graph `Signal` observations and retractions consumed by `KafkaProjection`, `FeatureViewJob` and downstream subscribers. |
| `FEATURES` | `signals.features.v1` | Latest `FeatureVector` projection available to downstream subscribers. |
| `REJECTED` | `transactions.rejected.v1` | Sanitized raw processing rejection metadata with position and reason. |

## `WireValues`

A package-private final validation utility called by the four record constructors. `token` enforces non-null, nonblank, length-bounded strings without ISO control characters. `optionalToken` accepts absence and applies the same checks to supplied values. `revision` requires a nonnegative revision and positive business time. Each record supplies its field names, limits, and business-specific constraints. [WireValues.java](../../signal-contracts/src/main/java/io/bankstream/contracts/WireValues.java)
