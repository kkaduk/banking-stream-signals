# 1. Logical view

[Architecture index](README.md) · [Process view](process.md) · [Development view](development.md)

The backend has three main responsibilities. It accepts a revisioned transaction stream, derives bounded evidence about transaction activity, and makes observations available for independent evaluation. Kafka carries the interfaces between processes. Oracle holds current relational and graph projections, signal revisions, and the graph outbox.

## System context and responsibilities

```mermaid
flowchart LR
    P["Transaction producer"] --> K["Kafka raw transaction topic"]
    K --> L["Flink lifecycle and online analysis"]
    L --> C["Canonical revisions and edge changes"]
    L --> A["Online signals"]
    C --> S["Spring Kafka projection"]
    A --> S
    S --> O[("Oracle transaction and graph projection")]
    O --> W["Seed-driven graph analysis"]
    W --> O
    W --> G["Kafka graph signals"]
    G --> S
    A --> F["Flink feature assembly"]
    G --> F
    A --> E["Downstream evaluator"]
    G --> E
    F --> E
    O --> Q["Read API"]
    Q --> R["Investigator or integration client"]
```

The [process view](process.md#kafka-interfaces) lists topic keys, producer and consumer boundaries.

| Logical capability | Responsibilities | Main entry points |
| --- | --- | --- |
| Wire boundary | Validate shared transaction, edge, signal, and vector envelopes. Provide the common Kafka topic names and JSON codec. | `TransactionEvent`, `GraphEdge`, `Signal`, `FeatureVector`, `Topics`, `Json` |
| Lifecycle resolution | Decode raw records, compare revisions by transaction ID, determine detector eligibility, and derive typed graph edges. | `KafkaTransactionReader`, `CanonicalLifecycle`, `ResolvedTransaction` |
| Online detection | Attach keyed branches over the eligible canonical stream. Emit observations with evidence, scope, and coverage markers. | `SignalPipeline`, `SignalDetector`, `SignalOutput` and the registered providers |
| Oracle projection | Apply Kafka records to revision-aware relational tables and derive the SQL property graph from stored vertices and edges. | `KafkaProjection`, `OracleSignalStore` |
| Warm graph analysis | Select configured seed observations, sample the graph at a business-time cutoff, calculate findings, and stage and relay results. | `GraphWorker`, `OracleGraphAnalytics`, `GraphSample`, `GraphBounds`, `WarmGraphDetector` |
| Feature assembly | Maintain one selected observation per entity, algorithm, and scope. Publish compacted feature vectors. | `FeatureViewJob`, `FeatureView` |
| Query and operations | Serve entity signals, current features and neighborhoods. Expose application health, and production and projection metrics. | `SignalQueryController`, `SignalServiceApplication`, Actuator and Micrometer |

The backend emits observations for a downstream evaluator. Evaluation policies, payment authorization, and investigation decisions are external responsibilities.

## Core concepts and relationships

```mermaid
classDiagram
    class TransactionEvent
    class ResolvedTransaction
    class GraphEdge
    class Signal
    class FeatureVector
    class GraphSample
    class CanonicalLifecycle
    class SignalDetector {
        <<interface>>
    }
    class OracleGraphAnalytics
    class OracleSignalStore
    class FeatureView
    CanonicalLifecycle ..> TransactionEvent : accepts a lifecycle revision
    CanonicalLifecycle ..> ResolvedTransaction : forwards eligible revisions
    CanonicalLifecycle ..> GraphEdge : derives relationship revisions
    SignalDetector ..> ResolvedTransaction : receives the online stream
    SignalDetector ..> Signal : emits detector observations
    OracleSignalStore ..> GraphEdge : persists latest edge state
    OracleSignalStore ..> GraphSample : supplies sampled relations
    OracleGraphAnalytics ..> GraphSample : calculates graph features
    OracleGraphAnalytics ..> Signal : reads seeds and creates findings
    FeatureView ..> Signal : selects scoped observations
    FeatureVector "1" o-- "0..*" Signal : contains by family
```

The diagram shows logical relationships. At the Java boundary, the detector interface takes a `DataStream<ResolvedTransaction>` and returns a `DataStream<KafkaEvent>`. The envelope carries a serialized `Signal`, keeping the contract separate from Flink's runtime-specific types. [Flink detector interface](../../signal-flink/src/main/java/io/bankstream/flink/SignalDetector.java)

| Concept | Identity and state | Meaning |
| --- | --- | --- |
| Transaction occurrence | `transactionId` and increasing `revision` | Each revision supplies the complete replacement transaction. Business time is an epoch millisecond value. Amounts are integer minor units with an uppercase currency. |
| Typed entity | A type and an opaque token such as `ACCOUNT:<token>` | Transfer endpoints use account IDs. A device, card, IP, or merchant can be a graph association, detector subject, or graph target. |
| Edge occurrence | A stable ID derived from transaction ID and relationship type | A transaction can produce several edges. A higher revision updates the same edge occurrence or deactivates it. |
| Online signal occurrence | A deterministic ID derived from algorithm version, subject, and evidence identity | Built-in online detectors publish active revision 1. They report the first eligible posted history seen by their state, plus eligible declines for the sequence detector. |
| Graph signal occurrence | Algorithm plus a hash of the seed signal ID and output subject | The output inherits the seed revision and cutoff. Its subject is either the seed or a reached entity. A later seed revision can replace or retract a previous result. |
| Feature family | Entity plus `algorithm` or `algorithm/scope` | `FeatureView` keeps a selected signal by family. A feature vector contains its active selections and timestamps for freshness assessment. |

The shared contract defines validation for required fields, status names, numeric features, and evidence. Signal revision numbers describe versions of one observation. They have meaning together with the signal ID. [Contract catalog](classes-contracts.md) · [Online signal factory](../../signal-flink/src/main/java/io/bankstream/flink/SignalOutput.java) · [Graph signal construction](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java)

## Online detector providers and observation families

| Registered provider | Responsibility | Observation IDs |
| --- | --- | --- |
| `StarCounterDetector` | Expands a transfer into sender, receiver, and available identifier observations. Aggregates five-minute panes by entity, role, and currency. | `VELOCITY`, `FAN_IN`, `FAN_OUT`, `SHARED_IDENTIFIER`, and the one-hop `NEIGHBORHOOD_SKETCH` |
| `AdjacencyDetector` | Keeps bounded outgoing counterparty history and emits a finding when it observes a new eligible neighbor. | `BOUNDED_ADJACENCY` |
| `TemporalCepDetector` | Groups eligible declines and postings by sender and evaluates a bounded event-time sequence. | `TEMPORAL_CEP` |
| `MotifDetector` | Builds eligible two-leg paths, emits relays and scoped two-hop sketches, and joins a qualifying closing leg into a cycle. | `RAPID_RELAY`, `CIRCULAR_TRANSFER_3`, and `NEIGHBORHOOD_SKETCH` with `TWO_HOP_RELAY` scope |
| `BucketedUnionFindDetector` | Measures growth in shard-local undirected connectivity across hourly and daily epochs. | `TIME_BUCKETED_UNION_FIND` |

The providers return independent observations through one transactional Kafka sink. The edge projection comes from accepted lifecycle revisions, so a posted transfer can appear in the graph even when its activity produces no online threshold signal. [Flink class catalog](classes-flink.md)

## Graph findings and logical data ownership

`OracleSignalStore` presents the relational projection and samples the property graph. `OracleGraphAnalytics` uses that bounded sample to produce taint and target scores, landmark and target distances, personalized rank and target rank, local temporal community statistics, and structural embedding observations. The embedding may include a nearest-subject cosine distance. Default seed selection uses `FAN_IN` and `RAPID_RELAY`. Other online observations flow through storage, reads, and feature assembly under those defaults. [Oracle class catalog](classes-oracle.md) · [Spring service class catalog](classes-service.md)

| Owner | State it maintains | Related data |
| --- | --- | --- |
| Online Flink operators | Latest raw revision in retained keyed state, first-post eligibility, detector buffers, event-time windows, and counters | Kafka raw offsets and transactional result topics |
| Oracle transaction projection | Latest stored transaction per ID | Canonical revisions consumed from Kafka |
| Oracle graph projection | Typed vertices and latest edge per edge ID | `bs_transaction_graph` maps stored vertices and edges into a SQL property graph |
| Oracle signal projection | Revision history and highest revision per signal ID | Current rows with seed work markers, and feature queries over active signal occurrences |
| Graph worker | Pending assessment and outbox records, plus vectors when vector search is enabled | Seed observations and Oracle's retained edge states |
| Flink feature job | A selected observation per subject and family, bounded by retention and payload budget | Compacted vectors keyed by subject |

A seed's event-time cutoff applies to the **currently retained edge revisions** when the worker obtains its consistent read view. Historical reads reflect the currently projected corrections. The outbox holds graph findings until the worker publishes them and the signal projection independently consumes them. [Oracle schema](../../signal-oracle/src/main/resources/oracle/schema.sql) · [Oracle query and projection implementation](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java)

## Consumer interfaces

External evaluators can consume observations individually from `signals.online.v1` and `signals.graph.v1`, or consume the per-subject view on `signals.features.v1`. Operators and lookup clients can use five read-only routes under `/api/v1`.

| Route | Responsibility |
| --- | --- |
| `/customers/{customerId}/profile` | Read current account, card and active feature counts with a per-customer grant. |
| `/signals/{signalId}` | Retrieve the highest persisted revision of an individual observation. |
| `/entities/{subjectId}/signals` | Retrieve recent current signal occurrences for a typed subject. |
| `/entities/{subjectId}/features` | Choose the latest active occurrence per algorithm and scope in Oracle. |
| `/entities/{subjectId}/neighborhood` | Retrieve bounded active edge observations with an event-time filter and outgoing transfer semantics. |

The feature topic and Oracle features endpoint apply their selection independently. After a retraction of a selected occurrence, the feature job omits that value. Oracle can return an older active occurrence of the same family. The [process view](process.md#feature-assembly) describes ordering and timing. [OpenAPI contract](../openapi.yaml) · [Query controller](../../signal-service/src/main/java/io/bankstream/service/SignalQueryController.java)
