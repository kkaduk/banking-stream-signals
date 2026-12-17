# `signal-service` class catalog

[Architecture index](README.md) · [Logical view](logical.md) · [Process view](process.md)

The `io.bankstream.service` package contains seven top-level types and four named nested types. The Spring Boot process assembles the read API, Kafka-to-Oracle projection and scheduled Oracle graph evaluation with independent role switches. It shares an `OracleSignalStore` and, when projection or graph work is enabled, one Kafka producer per process. [Service configuration](../../signal-service/src/main/resources/application.properties)

## Relationships

```mermaid
classDiagram
    class Publisher["KafkaProducer of String and String"]
    class Rollup["MeterRegistry"]
    class ProjectionWorker["KafkaProjection.Worker"]
    class BatchWriter["KafkaProjection.BatchWriter"]
    class Rejection["KafkaProjection.Rejection"]
    class Neighborhood["SignalQueryController.Neighborhood"]
    class DataSource
    SignalServiceApplication ..> KafkaSettings : binds
    SignalServiceApplication ..> GraphSettings : binds
    SignalServiceApplication ..> OracleSignalStore : constructs
    OracleSignalStore --> DataSource : obtains JDBC connections
    KafkaPublishing ..> KafkaSettings : reads producer properties
    KafkaPublishing ..> Publisher : constructs and closes
    KafkaProjection --> KafkaSettings : configures consumers
    KafkaProjection *-- ProjectionWorker : owns threads
    KafkaProjection ..> OracleSignalStore : binds write methods
    ProjectionWorker --> BatchWriter : writes a poll batch
    ProjectionWorker *-- KafkaConsumer : owns one client at a time
    ProjectionWorker ..> Rejection : creates invalid record metadata
    ProjectionWorker --> Publisher : publishes rejections
    ProjectionWorker --> Rollup : records outcomes and lag
    GraphWorker --> GraphSettings : reads work limits
    GraphWorker *-- OracleGraphAnalytics : constructs and invokes
    GraphWorker --> OracleSignalStore : polls and updates
    OracleGraphAnalytics --> OracleSignalStore : reads graph and embeddings
    GraphWorker --> Publisher : publishes graph signals
    GraphWorker --> Rollup : records graph timings and outcomes
    SignalQueryController --> OracleSignalStore : queries projections
    SignalQueryController ..> Neighborhood : returns
    Neighborhood o-- GraphEdge : contains
```

## Application and configuration

| Type | Responsibility and direct relationships |
| --- | --- |
| [`SignalServiceApplication`](../../signal-service/src/main/java/io/bankstream/service/SignalServiceApplication.java) | Starts Spring Boot, enables scheduling, registers `KafkaSettings` and `GraphSettings` for configuration binding, and creates the `OracleSignalStore` bean over the application JDBC `DataSource`. Component discovery activates the HTTP, projection and graph roles according to their properties. |
| [`KafkaSettings`](../../signal-service/src/main/java/io/bankstream/service/KafkaSettings.java) | Validates `signals.kafka` settings and constructs client properties. Each role uses a separate group suffix, `read_committed`, manual commits and earliest offsets when a group has no position. The producer uses `acks=all`, idempotence and gzip. The `properties` map supplies common client settings such as transport configuration, with required behavior set by the record after the map is applied. `KafkaProjection` uses its consumer properties and `KafkaPublishing` uses its producer properties. |
| [`KafkaPublishing`](../../signal-service/src/main/java/io/bankstream/service/KafkaPublishing.java) | Defines and closes the shared `KafkaProducer<String, String>` when projection or graph evaluation is enabled. `KafkaProjection.Worker` sends quarantine records and `GraphWorker` sends graph signal revisions through that bean. |
| [`GraphSettings`](../../signal-service/src/main/java/io/bankstream/service/GraphSettings.java) | Validates `signals.graph` settings for enabled seeds, settling delay, lookback, seed and output batch sizes, hop, vertex and neighbor limits, iteration rounds and approximate search. When graph evaluation is enabled, its seed budget must give every configured algorithm at least one slot. `GraphWorker` uses the settings to construct `OracleGraphAnalytics` and schedule bounded work. The scheduler reads `signals.graph.poll-delay` directly. |

## Projection and graph execution

| Type | Responsibility and direct relationships |
| --- | --- |
| [`KafkaProjection`](../../signal-service/src/main/java/io/bankstream/service/KafkaProjection.java) | Implements Spring `SmartLifecycle` and starts the configured number of workers per topic. It binds `transactions.canonical.v1` to `TransactionEvent` and `OracleSignalStore.recordTransactions`, `graph.edges.v1` to `GraphEdge` and `recordEdges`, and `signals.online.v1` and `signals.graph.v1` to `Signal` and `recordSignals`. It supplies each worker a shared producer, settings and `MeterRegistry`. On shutdown it wakes consumers and joins worker threads within a shared deadline. |
| [`KafkaProjection.Worker<T>`](../../signal-service/src/main/java/io/bankstream/service/KafkaProjection.java) | Owns a thread and one active consumer for a single role. It decodes payloads through `Json`, writes valid records via `BatchWriter`, waits for broker acknowledgments for rejected records, then commits offsets. It resumes failed work with a replacement consumer and exponential backoff from one to thirty seconds. It instruments batch outcomes, duration, business event age, retries, Kafka lag and broker connectivity. |
| [`KafkaProjection.BatchWriter<T>`](../../signal-service/src/main/java/io/bankstream/service/KafkaProjection.java) | Functional interface between a worker and a JDBC batch operation. Accepts the valid records from a poll, returns the count reported as written by the bound store method, and propagates `SQLException` to the worker's retry path. |
| [`KafkaProjection.Rejection`](../../signal-service/src/main/java/io/bankstream/service/KafkaProjection.java) | Carries source topic, partition, offset, Kafka record timestamp and reason for a malformed projection record. Its `topic:partition:offset` identity becomes the Kafka key. The emitted record carries source position and a reason code while omitting the input payload. |
| [`GraphWorker`](../../signal-service/src/main/java/io/bankstream/service/GraphWorker.java) | Runs a fixed-delay cycle when the graph role is enabled. It first drains unpublished outbox rows and defers fresh analysis if that batch fills. It then allocates seed work across the configured algorithms, calls `OracleGraphAnalytics.analyze` and asks `OracleSignalStore` to stage the revision and its outbox publications atomically. It sends `Signal` outputs to `signals.graph.v1` keyed by signal ID and marks each revision published after broker acknowledgment. Micrometer records analysis duration, staged seeds, published revisions, full outbox batches and retries. |

## Read API

| Type | Responsibility and direct relationships |
| --- | --- |
| [`SignalQueryController`](../../signal-service/src/main/java/io/bankstream/service/SignalQueryController.java) | Maps the read-only `/api/v1` routes to `OracleSignalStore`. The entity feature route returns the latest active signal per algorithm and scope. The entity signals route returns current occurrence revisions, including inactive ones. The signal ID route returns one occurrence or HTTP 404. The neighborhood route selects a bounded one-hop time slice of graph edges. It validates identifiers, limits and time ranges, maps invalid requests to HTTP 400 and returns a sanitized HTTP 503 for SQL failures. |
| [`SignalQueryController.Neighborhood`](../../signal-service/src/main/java/io/bankstream/service/SignalQueryController.java) | Response record containing the subject, effective `from` and `asOf` bounds, `limitReached` and matching `GraphEdge` rows. `limitReached` means the number of returned rows equals the requested cap. Clients can issue another query with adjusted time bounds. |

The [OpenAPI contract](../openapi.yaml) documents HTTP parameters and representations. See the [Oracle catalog](classes-oracle.md) for the store and graph analytics methods and the [contracts catalog](classes-contracts.md) for the types crossing Kafka and HTTP boundaries.
