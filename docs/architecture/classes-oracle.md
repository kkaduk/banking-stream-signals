# Logical view class catalogue for `signal-oracle`

This Maven module owns JDBC projections, Oracle SQL property graph access, bounded warm graph computation, and the warm detector extension interface. Its five top-level and nine named nested production types live in `io.bankstream.oracle`. See the [logical view](logical.md) for module boundaries and the [process view](process.md) for timing and recovery. [Module POM](../../signal-oracle/pom.xml) · [Oracle setup](../../signal-oracle/README.md)

```mermaid
flowchart LR
    Projection[KafkaProjection] -->|transaction, edge and signal batches| Store[OracleSignalStore]
    Query[SignalQueryController] -->|signal and neighborhood reads| Store
    Worker[GraphWorker] -->|pending seeds and outbox| Store
    Worker -->|evaluate seed| Analytics[OracleGraphAnalytics]
    Analytics -->|sample and optional nearest vector| Store
    Analytics -->|supplies validated budget| Bounds[GraphBounds]
    Store -->|builds| Sample[GraphSample]
    Bounds -->|constrains| Sample
    Analytics -->|calls providers| Detector[WarmGraphDetector]
    Sample -->|supplied to| Detector
    Store -->|JDBC and SQL property graph| Oracle[(Oracle Database)]
```

## `OracleSignalStore`

Public JDBC adapter created by `SignalServiceApplication` with the Spring-managed `DataSource`. `KafkaProjection` calls its batch writers. `SignalQueryController` calls its read methods. `GraphWorker` polls work and acknowledges graph output through the store. `OracleGraphAnalytics` calls the package-level sample and vector operations. The adapter depends on JDBC and the shared wire contract, with Oracle JDBC supplied at runtime. [OracleSignalStore.java](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java) · [SignalServiceApplication.java](../../signal-service/src/main/java/io/bankstream/service/SignalServiceApplication.java) · [KafkaProjection.java](../../signal-service/src/main/java/io/bankstream/service/KafkaProjection.java) · [SignalQueryController.java](../../signal-service/src/main/java/io/bankstream/service/SignalQueryController.java) · [GraphWorker.java](../../signal-service/src/main/java/io/bankstream/service/GraphWorker.java) · [Module POM](../../signal-oracle/pom.xml)

### Projection and lookup methods

| Methods | Responsibility and relationships |
| --- | --- |
| `recordTransaction`, `recordTransactions` | Merge canonical `TransactionEvent` rows by transaction ID. An existing row advances on a greater revision. A `Document` binds the serialized event as a CLOB. |
| `recordEdge`, `recordEdges` | Materialize both endpoint vertices, locking them in lexical ID order within each edge update, then merge `GraphEdge` rows by edge ID. A greater revision can change endpoints, time, relationship, or active status. |
| `recordSignal`, `recordSignals` | Insert each `Signal` payload under `(signal_id, revision)`. An existing revision payload is preserved on duplicate delivery. A newly inserted revision advances the current pointer when its revision is greater. The inserted payload and any pointer change commit together. |
| `findSignal`, `findSignals` | Join the current pointer to its payload. The single lookup returns an optional latest revision for one occurrence. The subject lookup lists current revisions, including retractions, in descending event time and revision, with signal ID as the final ordering field. |
| `findFeatures` | Select the latest active current occurrence per `(algorithm, feature_scope)` for the subject using a SQL window function. A prior active occurrence in a family can appear after a newer occurrence has been retracted. Returns `Signal` values for the HTTP feature endpoint. |
| `neighborhood` | `GRAPH_TABLE` resolves the selected subject over a time window and maps rows to `GraphEdge` values, with duplicate edge objects collapsed in the HTTP-facing method. Application bounds permit a requested read limit of 1–1,000 at the store and 1–200 at the HTTP controller. |

### Graph work and consistency

- `pendingSeeds` reads unassessed current revisions by configured algorithm, older than the settling delay as measured from the current row's Oracle `updated_at`. Inactive current revisions are eligible so that `GraphWorker` can withdraw previous outputs. The worker's seed list controls which algorithm rows it polls. [OracleSignalStore.java](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java) · [GraphWorker.java](../../signal-service/src/main/java/io/bankstream/service/GraphWorker.java)
- `sample` opens a read-only Oracle transaction for all frontier reads in one `GraphSample`. The query matches active, currently projected graph revisions with `from <= eventTime <= asOf`. Transfer traversal follows the stored sender-to-receiver direction. The other relationship types are traversable in both directions. Each origin's observations are ordered by newest event time and then edge ID. The store reads one extra observation per origin so the sample can detect degree overflow. This consistency applies within the sample. The time filter selects the business times of the projected revisions visible to that transaction. [OracleSignalStore.java](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java) · [GraphSample.java](../../signal-oracle/src/main/java/io/bankstream/oracle/GraphSample.java)
- `stageSeedOutputs` locks the current seed row, verifies the seed revision still matches, and skips work already staged for that revision or later. Each supplied output must have the seed revision and a unique signal ID within the batch. The store compares the new outputs with the active outbox rows of the previously assessed revision. An occurrence that drops out becomes an inactive `Signal` with empty features at the new seed revision. Outbox rows and `work_revision` commit together. [OracleSignalStore.java](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java)
- `pendingGraphOutputs` reads unpublished rows in identity sequence order. `GraphWorker` waits for Kafka acknowledgement before calling `markGraphOutputPublished`. The commit gap permits repeat publication of the same stable signal ID and revision. The signal revision writer tolerates those repeats. [OracleSignalStore.java](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java) · [GraphWorker.java](../../signal-service/src/main/java/io/bankstream/service/GraphWorker.java)
- `storeAndCompare` uses a separate JDBC transaction. It retains one 32-dimensional `FLOAT32` vector per subject, advances the stored vector only for a greater business timestamp, and compares the supplied vector with eligible other subjects whose stored `event_time_ms` is at or before the seed cutoff. It requests the closest cosine match with Oracle approximate fetch at target accuracy 90 and returns an optional `SimilarEntity`. Graph sampling, optional vector DML, and outbox staging have their own transaction boundaries. [OracleSignalStore.java](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java) · [Vector index DDL](../../signal-oracle/src/main/resources/oracle/vector-index.sql)

Prepared statements use a configurable positive JDBC query timeout, defaulting to five seconds. The write helper transacts one supplied unit of work. On failure it rolls back and retries Oracle unique-key or deadlock errors at most twice after the original attempt if rollback succeeded. A duplicate signal revision is handled within `insertRevision` before it reaches that retry path. [OracleSignalStore.java](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java)

Settling is time-based because canonical edges and seed signals arrive through independent Kafka projections. A late edge correction can affect future samples. Re-evaluation of existing seeds is driven by new revisions of the seed signal. [GraphWorker.java](../../signal-service/src/main/java/io/bankstream/service/GraphWorker.java) · [KafkaProjection.java](../../signal-service/src/main/java/io/bankstream/service/KafkaProjection.java) · [OracleSignalStore.java](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java)

| Nested type | Responsibility and relationships |
| --- | --- |
| `OracleSignalStore.SimilarEntity` | Package-private result record with subject ID and cosine distance. Returned by `storeAndCompare`. `OracleGraphAnalytics` puts the distance in embedding features and the matched subject in evidence. |
| `OracleSignalStore.Document` | Private record marking a serialized contract payload. `document` builds it through `Json.write`. The statement binder streams its JSON value into CLOB columns. |
| `OracleSignalStore.SqlWork<T>` | Private functional interface for a result-producing JDBC operation that receives the transaction's `Connection` and can throw `SQLException`. `write` owns connection lifetime, commit, rollback, and eligible retries. |

### Oracle data model

| Schema object | Role and mapping |
| --- | --- |
| `bs_transaction` | One canonical revision per `transaction_id`, with epoch-millisecond event time and JSON CLOB from `TransactionEvent`. |
| `bs_vertex` | One vertex per `entity_id`. Both edge endpoints reference this table. |
| `bs_graph_edge` | Current `GraphEdge` columns by `edge_id`, including revision and `active`. Source and destination indexes support active time-window queries. |
| `bs_transaction_graph` | SQL property graph over the vertex and edge tables, exposing `graph_entity` vertices and `graph_observation` edges. `OracleSignalStore` uses `GRAPH_TABLE` against this schema object. |
| `bs_signal_revision` | Historical `Signal` payloads keyed by `(signal_id, revision)`, with Oracle receive time. |
| `bs_signal_current` | One current occurrence per signal ID, with a foreign key to the revision payload and denormalized algorithm, subject, scope, activity and event time. `work_revision` tracks assessed graph work. Virtual pending columns are populated only when work is outstanding. The pending index uses `pending_algorithm`. |
| `bs_graph_outbox` | Durable graph output revisions keyed by `(signal_id, revision)`. Stores the originating `seed_id`, activity, JSON payload, identity sequence and publication timestamp. Previous output rows supply the information required to build retractions. |
| `bs_graph_embedding` | Latest structural vector per subject and its seed event time. The optional `bs_graph_embedding_hnsw` cosine index is installed separately with vector memory configured. |

[Oracle schema DDL](../../signal-oracle/src/main/resources/oracle/schema.sql) · [Vector index DDL](../../signal-oracle/src/main/resources/oracle/vector-index.sql)

## `GraphBounds`

Package-private validated configuration record created by `OracleGraphAnalytics` from values passed by `GraphWorker`. It guards the warm path with 1–8 hops, 2–512 vertices, 1–128 neighbor observations per origin, 1–100 algorithm rounds, and a positive lookback. `OracleSignalStore` uses it for the SQL result budget, `GraphSample` uses it for traversal limits, and `OracleGraphAnalytics` uses it for time selection, weight decay, and bounded iteration. Deployment values come from the service's `GraphSettings`. [GraphBounds.java](../../signal-oracle/src/main/java/io/bankstream/oracle/GraphBounds.java) · [OracleGraphAnalytics.java](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java) · [GraphSettings.java](../../signal-service/src/main/java/io/bankstream/service/GraphSettings.java)

## `GraphSample`

Public record representing one seed's locally reachable graph. The factory `explore` starts with the seed at distance zero, walks frontiers breadth-first through `NeighborSource`, and retains adjacency, first-visit hop distances and predecessor observations. The factory returns immutable views. The observation limit counts edges, so different transaction observations can spend the budget for the same target. Degree and vertex overflow set `truncated`. The configured hop depth defines the sample horizon independently of that flag. `pathEvidence` follows predecessor observations and returns the ordered transaction IDs from the seed to the target. `OracleGraphAnalytics` and custom `WarmGraphDetector` providers consume the sample. [GraphSample.java](../../signal-oracle/src/main/java/io/bankstream/oracle/GraphSample.java)

| Nested type | Responsibility and relationships |
| --- | --- |
| `GraphSample.Neighbor` | Public record combining the traversal's `origin` and `target` with the contract `GraphEdge`. The edge retains the physical source and target even when the query traverses a bidirectional association in the inverse direction. [`GraphEdge`](classes-contracts.md#graphedge) is also exposed by the direct neighborhood lookup. |
| `GraphSample.NeighborSource` | Package-private functional interface used by `explore` to request `List<Neighbor>` for the current frontier. `OracleSignalStore.sample` supplies a callback backed by the same SQL connection for each hop. The interface lets graph traversal run on an in-memory fixture in tests. |

## `OracleGraphAnalytics`

Public warm graph coordinator constructed by `GraphWorker` with an `OracleSignalStore`, a validated budget, an approximate neighbor option, and optional providers. An inactive seed returns no current outputs so the store can retract prior outputs. An active seed samples `[max(0, seed.eventTime - lookback), seed.eventTime]`. A sample with at least one other reached subject runs the built-in algorithms. Providers receive the same bounded sample for every active seed, including seed-only samples. [OracleGraphAnalytics.java](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java) · [GraphWorker.java](../../signal-service/src/main/java/io/bankstream/service/GraphWorker.java)

The coordinator turns results into standard `Signal` instances. The signal ID includes the graph algorithm and a SHA-256 digest of seed signal ID and output subject, delimited by a null character before hashing. The seed supplies the output revision, event time, transaction ID and scope. The coordinator joins distinct graph evidence with seed evidence, keeps at most 24 IDs, and propagates applicable graph, seed and extension truncation flags. The result list is immutable. `GraphWorker` stages it and publishes it to `signals.graph.v1`, where both `KafkaProjection` and `FeatureViewJob` can consume it. [OracleGraphAnalytics.java](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java) · [GraphWorker.java](../../signal-service/src/main/java/io/bankstream/service/GraphWorker.java)

### Built-in computations

| Signal family | Algorithm and downstream measurement |
| --- | --- |
| `GRAPH_TAINT`, `GRAPH_TAINT_TARGET` | Bounded weighted propagation starts with strength 1.0 at the seed, multiplies by edge weight and halves the score at every hop, discards scores below 0.01, and retains the strongest path per reached target. The summary describes peak strength and reach. Up to eight target outputs carry their strength and path evidence. |
| `GRAPH_LANDMARK_DISTANCE`, `GRAPH_LANDMARK_TARGET` | Uses first-visit breadth-first distances from the seed. The summary describes reach, count of first-hop subjects and maximum observed distance. Up to eight nearest targets carry distance and predecessor evidence. |
| `GRAPH_PERSONALIZED_PAGERANK`, `GRAPH_PAGERANK_TARGET` | Iterates normalized weighted transitions with 0.85 damping and restart at the seed, including dangling mass from vertices with zero outgoing observations. Stops at the configured round limit or L1 residual of at most 0.0001. Outputs rank and convergence details. Up to eight target outputs carry personalized rank and the residual. |
| `GRAPH_TEMPORAL_LABEL` | Iteratively updates local labels using weighted neighbor votes and an incumbency bonus. Outputs the number of reached vertices sharing the seed's final label, changes in the last round, and the iteration count. |
| `GRAPH_EMBEDDING` | Hashes entity type, degree bucket and weighted neighbor types into 32 dimensions and runs two weighted aggregation rounds. Outputs dimension count and the seed vector norm. With approximate neighbor search enabled and a nonzero norm, it can also emit the nearest eligible subject's cosine distance and use that subject as evidence. |

The shared weighted representation uses relationship confidence multiplied by exponential time decay whose half-life equals the lookback. Confidence is 0.95 for transfer, 0.85 for shared card, 0.60 for shared device, 0.15 for shared IP or merchant, and 0.25 for other relationships. The measures describe the retained local sample. Downstream policy decides how to combine evidence and thresholds. [OracleGraphAnalytics.java](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java)

| Nested type | Responsibility and relationships |
| --- | --- |
| `OracleGraphAnalytics.WeightedArc` | Private record containing target subject, relationship, transaction ID and weighted confidence. Constructed from each `GraphSample.Neighbor` retained in adjacency. |
| `OracleGraphAnalytics.WeightedGraph` | Private record of arcs and total outgoing weight per subject. Built once per analyzed sample and reused by taint, PageRank, temporal labeling and embedding. |
| `OracleGraphAnalytics.PathScore` | Private record pairing propagated strength with ordered evidence. The taint traversal retains the strongest candidate for a subject across the bounded hops. |

## `WarmGraphDetector`

Public extension interface with `algorithm()` and `detect(Signal seed, GraphSample sample)`. A provider computes findings from the seed and bounded sample. Register its class in `META-INF/services/io.bankstream.oracle.WarmGraphDetector` on the service classpath for Java `ServiceLoader`, or supply it explicitly to the coordinator constructor. The coordinator rejects algorithm names outside `[A-Z][A-Z0-9_]{0,99}` and duplicate names, including built-in names. It converts the first eight findings per provider into regular graph signals and flags a provider overflow. Use distinct output subjects within one provider's returned batch so staged signal identities stay unique. [WarmGraphDetector.java](../../signal-oracle/src/main/java/io/bankstream/oracle/WarmGraphDetector.java) · [OracleGraphAnalytics.java](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java) · [OracleSignalStore.java](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java)

`WarmGraphDetector.Finding` is the public nested result record with target subject, numeric feature map, and evidence list. Its constructor copies the collections. `OracleGraphAnalytics` applies the normal `Signal` validation, constructs identity and revision, and supplies evidence limits. `GraphWorker` and `OracleSignalStore` then use the same outbox and retraction flow for provider results. [WarmGraphDetector.java](../../signal-oracle/src/main/java/io/bankstream/oracle/WarmGraphDetector.java) · [OracleGraphAnalytics.java](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java) · [GraphWorker.java](../../signal-service/src/main/java/io/bankstream/service/GraphWorker.java)
