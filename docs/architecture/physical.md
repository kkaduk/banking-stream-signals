# 4. Physical view

[Architecture index](README.md) · [Process view](process.md) · [Scenarios](scenarios.md)

The backend deploys a Kafka cluster, a Flink cluster with two jobs by default or [split detector jobs](operations.md), Oracle AI Database, and one or more Spring Boot service instances. The model places event-time computations in Flink, asynchronous persistence and graph scheduling in Spring Boot, and searchable graph and signal state in Oracle. The producer and evaluators are external to this deployment.

## Runtime nodes and communication

```mermaid
flowchart LR
    Source[Transaction producer]
    Evaluator[Signal and feature consumers]
    Client[Read API client]
    Operator[Platform operator]
    Scraper[Prometheus]

    subgraph Kafka[Kafka brokers and controllers]
        Raw[Raw transactions]
        Canonical[Canonical transactions and graph edges]
        Signals[Online and graph signals]
        Features[Compacted entity features]
        Rejects[Transaction and projection rejections]
    end
    subgraph Flink[Flink cluster]
        JM[JobManager]
        subgraph TM[TaskManager slots]
            Online[Transaction job subtasks]
            Feature[Feature job subtasks]
        end
    end
    Checkpoints[(Shared checkpoint storage)]
    subgraph Spring[Spring Boot service instance roles]
        Projection[Kafka projection]
        GraphWork[Graph scheduler and outbox publisher]
        API[Read API]
    end
    Oracle[(Oracle AI Database and SQL property graph)]

    Source --> Raw
    Raw --> Online
    JM -->|Schedule and coordinate| Online & Feature
    Online --> Canonical & Signals & Rejects
    Signals --> Feature
    Feature --> Features
    TM -->|State snapshots| Checkpoints
    JM -->|Checkpoint metadata and restore| Checkpoints
    Canonical & Signals --> Projection
    Projection --> Rejects
    Projection -->|JDBC writes| Oracle
    GraphWork <-->|JDBC sampling and outbox| Oracle
    GraphWork --> Signals
    API -->|JDBC reads| Oracle
    Client -->|HTTP queries| API
    Signals & Features --> Evaluator
    Operator -->|REST and UI| JM
    Scraper -->|Actuator scrape| Spring
```

The Kafka boxes represent topic families on the same cluster. The two rejection topics have separate producers and meanings. The Spring roles may coexist in one JVM or be enabled on separate JVMs using the same service artifact. Oracle SQL Property Graph `bs_transaction_graph` is defined over tables in the Oracle application schema. It shares the database listener, JDBC pool and data lifecycle of the relational projection. [Topic contracts](logical.md) · [Oracle schema](../../signal-oracle/src/main/resources/oracle/schema.sql) · [Service role properties](../../signal-service/src/main/resources/application.properties)

| Node or artifact | Placement and run-time responsibility |
| --- | --- |
| Kafka brokers and controllers | Hold partition logs and consumer offsets and coordinate transactional writers. The backend provisions ten topics explicitly. `signals.features.v1` uses `compact,delete` and the other topics use `delete`. The provisioning script defaults to 24 partitions per topic, replication factor three, minimum in-sync replicas two and seven days of retention. These are configurable provisioning defaults. [Topic provisioning](../../ops/create-topics.sh) |
| Flink JobManager | Hosts submission and operations REST endpoints and coordinates job execution, checkpoint completion, and restore. The same cluster can run both jobs independently. [Flink 1.20 cluster architecture](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/flink-architecture/) |
| Flink TaskManagers | Execute job subtasks in slots and hold local working RocksDB state. The online job `bankstream-transaction-signals` runs `io.bankstream.flink.SignalPipeline`. The feature job `bankstream-feature-view` runs `io.bankstream.flink.view.FeatureViewJob`. Both come from `signal-flink/target/signal-flink-1.0.0-SNAPSHOT-job.jar`. The shaded job contains the application, the shared contracts and the Kafka connector. The Flink 1.20.5 runtime and RocksDB state backend are provided by the cluster. [Flink build](../../signal-flink/pom.xml) · [Transaction job](../../signal-flink/src/main/java/io/bankstream/flink/SignalPipeline.java) · [Feature job](../../signal-flink/src/main/java/io/bankstream/flink/view/FeatureViewJob.java) |
| Spring Boot instance | Runs `signal-service/target/signal-service-1.0.0-SNAPSHOT.jar` with its sibling `lib/` directory and Java 17 or newer. `SIGNAL_API_ENABLED`, `KAFKA_PROJECTION_ENABLED` and `GRAPH_WORKER_ENABLED` select read, projection and graph roles independently. The default has API and projection enabled and graph work disabled. `signal-oracle` and `signal-contracts` are JVM libraries. [Service build](../../signal-service/pom.xml) · [Application wiring](../../signal-service/src/main/java/io/bankstream/service/SignalServiceApplication.java) · [Runtime properties](../../signal-service/src/main/resources/application.properties) |
| Oracle AI Database 26ai | Hosts the transaction and signal projections, graph vertices and edges, graph evaluation work, outbox, embeddings, indexes and SQL property graph in the provisioned schema. Install `schema.sql` and provision the optional `vector-index.sql` when enabling indexed approximate neighbor search. Oracle SQL and JDBC serve graph sampling and any enabled neighbor search. [Base schema](../../signal-oracle/src/main/resources/oracle/schema.sql) · [Optional vector index](../../signal-oracle/src/main/resources/oracle/vector-index.sql) |
| Operations clients | Prometheus can scrape Spring Actuator. Operators inspect Flink checkpoint and task telemetry through Flink REST or its web UI. The included Prometheus configuration scrapes the service and loads example alert rules. [Prometheus scrape](../../ops/prometheus.yml) · [Alert rules](../../ops/prometheus-rules.yml) · [Flink REST API](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/rest_api/) |

## Data placement and restart boundaries

| State | Durable location and recovery behavior |
| --- | --- |
| Transaction and output logs | Kafka holds retained raw, intermediate, output and quarantine records. It also stores consumer group offsets and transactional producer metadata. Retention and compaction place limits on recovery from source replay. The feature topic holds the latest available values by subject within its retention policy. |
| In-flight stream state and source progress | Both Flink jobs use incremental embedded RocksDB and exactly-once checkpointing. Shared durable checkpoint storage holds operator state, source positions and sink state. Externalized checkpoints are retained on job cancellation. Give each job its own checkpoint path, group and transactional ID namespace. The feature job appends `-features` to the supplied group and transactional ID prefix. A saved checkpoint or savepoint is supplied for explicit stateful redeployment. The supported restore path and durable storage must survive the loss of a TaskManager. [Transaction job](../../signal-flink/src/main/java/io/bankstream/flink/SignalPipeline.java) · [Feature job](../../signal-flink/src/main/java/io/bankstream/flink/view/FeatureViewJob.java) · [Flink checkpoints](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/checkpoints/) |
| Searchable projection and graph work | Oracle transactions persist revision-aware updates, seed state and graph work. The projection consumer commits its Kafka position after the database batch and any quarantine acknowledgments. A restart can replay records already present in Oracle. The projection keys and revision predicates handle that replay. [Projection worker](../../signal-service/src/main/java/io/bankstream/service/KafkaProjection.java) · [Oracle store](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java) |
| Pending graph publication | Oracle persists each staged graph revision in the outbox until a worker receives Kafka acknowledgment and records publication. A send followed by an interrupted status update can publish the same revision again. Consumers should apply the signal ID and revision contract. [Graph worker](../../signal-service/src/main/java/io/bankstream/service/GraphWorker.java) · [Oracle store](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java) |

## Runtime configuration

| Area | Settings and effect |
| --- | --- |
| Kafka access and identity | Both runtimes take `KAFKA_BOOTSTRAP_SERVERS`. Flink also accepts `--brokers`, `--group` and `--transaction-prefix`. Service projection groups combine `KAFKA_PROJECTION_GROUP` with the role suffix. Use consistent groups for replicas of the same role and unique transactional prefixes for independent Flink job deployments. Flink passes `--kafka.<property>` through to Kafka clients. The service passes the `signals.kafka.properties` map. The packaged clients support uncompressed and gzip batches. [Flink options](../../signal-flink/src/main/java/io/bankstream/flink/FlinkOptions.java) · [Kafka settings](../../signal-service/src/main/java/io/bankstream/service/KafkaSettings.java) · [Kafka provisioning notes](../../README.md#build-and-run) |
| Checkpoint and Kafka transaction timing | Configure job-specific `--checkpoints` paths. Defaults are a one-second interval, a sixty-second checkpoint timeout, and a five-minute Kafka transaction timeout. The code requires the transaction timeout to exceed the sum of the checkpoint interval and timeout. The broker must permit the selected producer timeout. Internal consumers set `read_committed`. External evaluators should set the same isolation level when consuming transactional Flink output. [Flink options](../../signal-flink/src/main/java/io/bankstream/flink/FlinkOptions.java) · [Flink Kafka delivery guarantees](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/#fault-tolerance) |
| Event-time and feature behavior | Flink defaults allow two seconds of out-of-orderness and mark a quiet source idle after fifteen seconds. Deduplication state retention defaults to forty-eight hours. Feature retention defaults to twenty-four hours and feature updates coalesce for one hundred milliseconds. Configure them with the options and `FEATURE_RETENTION_MS` and `FEATURE_FLUSH_MS`. [Flink options](../../signal-flink/src/main/java/io/bankstream/flink/FlinkOptions.java) · [Feature job](../../signal-flink/src/main/java/io/bankstream/flink/view/FeatureViewJob.java) |
| Projection workers and JDBC | Each enabled projection instance creates seven times `KAFKA_PROJECTION_WORKERS` consumers, with a default of one worker per projected topic and one hundred records per poll. `ORACLE_JDBC_URL`, `ORACLE_USER`, `ORACLE_PASSWORD` and `ORACLE_POOL_SIZE` set JDBC connectivity and the per-process pool. The default pool has twenty-four connections. API reads, projection writes and graph queries share it when the roles coexist. [Runtime properties](../../signal-service/src/main/resources/application.properties) · [Projection classes](classes-service.md) |
| Graph work | `GRAPH_SEED_ALGORITHMS`, `GRAPH_SETTLE_DELAY`, `GRAPH_POLL_DELAY`, `GRAPH_LOOKBACK`, batch limits and graph bounds control when a seed is eligible and how much work one cycle can take. The default seeds are `FAN_IN` and `RAPID_RELAY`, with a ten-second settle delay, a two-second poll delay and a twenty-four-hour lookback. `GRAPH_ANN_ENABLED` enables vector persistence and neighbor queries for nonzero embeddings. Indexed approximate execution depends on the vector index and Oracle optimizer. [Runtime properties](../../signal-service/src/main/resources/application.properties) · [Oracle classes](classes-oracle.md) · [Oracle SQL reference](https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/SELECT.html) |

## Single-host backend deployment

The [backend runbook](../../README.md#build-and-run) shows how to connect an existing broker, Flink runtime and Oracle instance to the backend artifacts on one host. Run the jobs and service with these development settings when all components share that host. Give each job a separate checkpoint path.

| Infrastructure | Local placement |
| --- | --- |
| Kafka | The default application bootstrap address is `localhost:9092`. A single broker uses replication factor and minimum ISR of one for application topics. Set the broker's offset and transaction-state replication settings for single-broker operation as well. [Provisioning script](../../ops/create-topics.sh) |
| Flink | Run the JobManager and enough TaskManager slots for both jobs. The runbook's `file:///tmp/bankstream-online` and `file:///tmp/bankstream-features` locations illustrate distinct single-host checkpoint paths. Use persistent shared storage for recovery across hosts. [Flink options](../../signal-flink/src/main/java/io/bankstream/flink/FlinkOptions.java) |
| Oracle | The default JDBC target is `jdbc:oracle:thin:@//localhost:1521/FREEPDB1`. Install the schema and [delivery tables](../../signal-oracle/src/main/resources/oracle/delivery.sql) before starting projection. Provision an eligible vector index when testing indexed approximate search. Oracle can choose exact results when approximate search is unavailable. [Schema](../../signal-oracle/src/main/resources/oracle/schema.sql) · [Oracle SQL reference](https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/SELECT.html) |
| Spring Boot | One process can run all four roles. Set `GRAPH_WORKER_ENABLED=true` to include graph processing and `SIGNAL_AUDIT_ENABLED=true` to verify delivery. The default HTTP bind address is `127.0.0.1:8086`. [Runtime properties](../../signal-service/src/main/resources/application.properties) |

## Production deployment boundaries

- **Network and identity.** Keep Kafka data listeners, Oracle JDBC, Flink internal traffic and operations endpoints reachable by their workloads and operators. The service defaults to loopback HTTP. Configure mutual TLS and exact grants for investigation access as described in the [runbook](operations.md). Limit access to Flink submission and Actuator endpoints. Use deployment-managed secrets and deployment-specific Kafka client security settings. Separate broker permissions for producing raw transactions, publishing each internal topic, consuming by group, and writing Flink transactional IDs. Assign Oracle privileges for schema installation and runtime access under the deployment's database controls. [Service build and read API](../../signal-service/pom.xml) · [Kafka client configuration](../../signal-service/src/main/java/io/bankstream/service/KafkaSettings.java) · [API contract](../openapi.yaml)
- **Availability and recovery.** Replicate Kafka data and its offset and transaction metadata across broker failures. Provide Flink coordinator recovery and shared checkpoint storage independent of worker hosts. Back up Oracle and validate restore and recovery objectives for both its relational state and its graph. Deployment configuration owns clustered rollout, failover and backup scheduling. [Topic provisioning](../../ops/create-topics.sh) · [Flink checkpoints](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/checkpoints/)
- **Capacity and scale.** Size Kafka partitions and Flink slots from throughput and measured key skew. A hot key still executes in one keyed subtask and increasing parallelism alone cannot split it. Allow for state growth, checkpoint I/O, event fan-out and catch-up after an outage. Scale projections within topic partition and Oracle connection budgets. If projecting from multiple replicas, use the same group per role for assignment. Graph replicas use expiring database claims for seeds and outbox rows. Size leases for queue waits and work duration. The configured graph and detector bounds trade coverage for bounded resource usage. Any production throughput or latency objective requires workload evidence. [Flink options](../../signal-flink/src/main/java/io/bankstream/flink/FlinkOptions.java) · [Oracle outbox persistence](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java)
- **Future agent placement.** An agent can run outside the backend and use the read API or Kafka outputs through authorized clients. The OpenAPI contract gives it stable retrieval operations for signals, features and bounded neighborhoods. [OpenAPI contract](../openapi.yaml)

## Operations and verification

| Surface | What operators can verify and how to interpret it |
| --- | --- |
| Kafka | Inspect under-replicated partitions, ISR, broker health, transaction coordinator errors, consumer-group lag and topic retention. Compare raw input, output and projection consumption independently. A healthy broker can still have backlog or stalled committed visibility for a transactional writer. |
| Flink REST and metrics | Verify that both jobs run, checkpoints complete and state, watermark, throughput and backpressure metrics stay within workload expectations. Compare subtasks to find skew. Detector approximation, rejection and eviction metrics indicate where bounds affect observed coverage. The included Prometheus example targets the Spring service. Flink metric reporters and Kafka or Oracle exporters are configured at deployment. [Flink REST API](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/rest_api/) |
| Service Actuator and logs | `/actuator/health/liveness` reports application liveness. `/actuator/health/readiness` checks application readiness and the Oracle datasource. Inspect Kafka projection connectivity, maximum consumer lag, retries, rejection outcome counts, batch duration and event age at `/actuator/prometheus`. Connectivity indicates a broker connection, with lag `-1` indicating unknown. Logs use JSON and avoid logging full rejected payloads. [Service properties](../../signal-service/src/main/resources/application.properties) · [Projection instrumentation](../../signal-service/src/main/java/io/bankstream/service/KafkaProjection.java) · [Log configuration](../../signal-service/src/main/resources/log4j2-spring.xml) |
| Graph work and Oracle | Monitor JDBC pool pressure, SQL latency, pending seeds and age of unpublished outbox rows. `bank.signals.graph.seconds` covers analysis and staging per seed. `bank.signals.graph.outbox.full.batches` counts full pre-analysis output batches that deferred new seed work. It gives evidence of publication pressure without being a backlog size. Graph search mode and evidence limits affect interpretation. [Graph instrumentation](../../signal-service/src/main/java/io/bankstream/service/GraphWorker.java) · [Oracle schema](../../signal-oracle/src/main/resources/oracle/schema.sql) |
| Existing scrape and alerts | The example scrape runs every fifteen seconds against `localhost:8086`. It loads alert expressions for scrape failures, projection retries, rejected records and projection batch p99. Adapt the scrape target and alert routing for the actual deployment. [Scrape configuration](../../ops/prometheus.yml) · [Alert expressions](../../ops/prometheus-rules.yml) |

Verify the physical path independently at ingress, committed online output, Oracle/API projection, graph publication and the feature topic. A healthy query endpoint can coexist with delayed projection or graph processing. The [repository runbook](../../README.md#build-and-run) provides topic, database, job submission and service commands and a bounded smoke fixture. [Scenarios](scenarios.md)
