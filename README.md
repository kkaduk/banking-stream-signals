# Banking Stream Signals

**Po polsku** · [Przewodnik biznesowy po 14 mechanizmach analizy transakcji](docs/przewodnik-biznesowy.md) · [Wersja PDF](output/pdf/przewodnik-biznesowy.pdf)

[Complete English handbook (HTML)](output/transaction-stream-lab.html) · [Dashboard and signal walkthrough](signal-demo/docs/field-guide.md) · [Enterprise review and recovery plan](docs/architecture/enterprise.md) · [Customer attribution and current profiles in Oracle 26ai](signal-oracle/customer-profile.md)

**Deployment change.** Apply [delivery.sql](signal-oracle/src/main/resources/oracle/delivery.sql) and provision the new Kafka topics before upgrading. Investigation endpoints now require a verified client certificate and an Oracle grant by default. See the [deployment, reconciliation and correction runbook](docs/architecture/operations.md).

For a manual Docker deployment and a dashboard that runs synthetic transactions through the detectors, see the [demo module](signal-demo/README.md).

The pipeline detects transaction-derived patterns and publishes evidence to Kafka for downstream evaluation. Java and Apache Flink handle the event-time processing. Oracle AI Database stores the latest transaction revisions, signal history, and property graph. A Spring Boot service maintains the Oracle projections, runs bounded graph analysis, and serves investigator and future agent queries.

## Architecture

The [business overview](docs/architecture/business-overview.md) explains how transaction monitoring teams use the findings and how to evaluate the system against business goals.

The [backend architecture documentation](docs/architecture/README.md) follows Kruchten’s 4+1 model. It includes a type-by-type catalog for the four backend Java modules.

```mermaid
flowchart LR
    raw["Kafka raw transactions"] --> hot["Flink lifecycle and detector fan-out"]
    raw --> service
    hot --> decisions["Kafka decisions and coverage exceptions"]
    decisions --> service
    hot --> online["Kafka online signals"]
    hot --> edges["Kafka canonical transactions and edge changes"]
    online --> service["Spring Boot projection and graph worker"]
    edges --> service
    service --> oracle["Oracle SQL, Property Graph and Vector Search"]
    oracle --> service
    service --> warm["Kafka graph signals"]
    warm --> service
    online --> view["Flink feature assembly"]
    warm --> view
    view --> vectors["Kafka entity feature vectors"]
    online --> evaluator["Downstream evaluator"]
    warm --> evaluator
    vectors --> evaluator
    oracle --> api["Spring Boot query API"]
    api --> clients["Investigators and agent adapters"]
```

| Maven module | Responsibility |
| --- | --- |
| [signal-contracts](signal-contracts) | Validated JSON records and versioned Kafka topic names |
| [signal-flink](signal-flink) | Checkpointed stream detectors and a separately deployable feature assembly job |
| [signal-oracle](signal-oracle) | Oracle JDBC projections, SQL property graph, vector schema, bounded graph algorithms, and the graph results outbox |
| [signal-service](signal-service) | Spring Boot Kafka projection, graph worker, read API and observability |

### Detection and evidence

| Family | Implementation |
| --- | --- |
| Transaction lifecycle and entity resolution | Flink deduplicates by transaction ID and revision. It uses typed account IDs and preserves card, device, IP and merchant tokens as observed associations. An association alone does not establish that two accounts have the same owner. |
| Star counters and neighborhood sketches | Five-minute event-time panes for entity, role and currency. Emits velocity, fan-in, fan-out and shared-identifier observations. Uses bounded exact distincts and HyperLogLog-style estimates for one-hop counterparts and bounded temporal two-hop paths. |
| Temporal CEP and incremental motifs | Bounded keyed sequence matching for a decline followed by a posted transfer. Staged keyed joins find rapid relays and three-transfer cycles, including when eligible legs arrive out of order. |
| Temporal adjacency and epoch connectivity | Bounded recent outgoing neighbors, plus 1-hour and 24-hour Union-Find on shard-local transfer fragments. Fragment signals carry scope and cap information. |
| Taint, landmark distance, temporal labels and personalized PageRank | The graph worker expands a capped, event-time-filtered Oracle property graph sample for each eligible signal, then calculates decayed strongest paths, bounded distances, neighbor-vote communities and personalized rank. The default seeds are `FAN_IN` and `RAPID_RELAY` observations. |
| Graph embeddings and ANN | Computes a bounded structural vector. Optional Oracle vector search finds similar entities among eligible stored vectors. |
| CDC and incremental feature store | Kafka carries edge updates to Oracle, including higher-revision deactivations. Oracle stores signals and current queryable features. The Flink feature job assembles a compacted Kafka view of the latest evidence per entity, detector and scope. |

Graph scores are proximity to **transaction behavior**. The system uses the transaction feed as its evidence source. The Oracle graph worker calculates per-seed local results using the latest edge projection filtered by business time. Queries do not reconstruct an old graph revision once an edge is replaced. Global component reconciliation and continuously maintained global rank are outside this bounded implementation. For authority over corrections and retries, retain the Kafka edge changelog and size the replay horizon to the feed.

### Kafka interfaces

| Topic | Key | Contract |
| --- | --- | --- |
| `transactions.raw.v1` | `transactionId` | Source lifecycle revision |
| `transactions.decisions.v1` | Transaction ID or invalid input position | Source position, observed time, outcome, available transaction and first-post eligibility |
| `signals.repair.v1` | Stable issue ID | Coverage reason, affected key, reference and time interval |
| `transactions.canonical.v1` | `transactionId` | Accepted revision with normalized fields |
| `graph.edges.v1` | `edgeId` | Typed directed transfer or observed identifier association |
| `signals.online.v1` | `signalId` | Online event-time observation |
| `signals.graph.v1` | `signalId` | Asynchronous Oracle graph observation or retraction |
| `signals.features.v1` | `subjectId` | Compacted entity vector, latest signal per detector and scope |
| `transactions.rejected.v1`, `projection.rejected.v1` | Source record position | Rejection metadata suitable for locating and repairing a source record |

Raw events carry `transactionId`, increasing `revision`, `eventTime` in epoch milliseconds, stable scoped `senderId` and `receiverId` tokens, non-negative integer `amountMinor`, a three-letter `currency`, and `status`. Supported statuses are `AUTHORIZED`, `POSTED`, `DECLINED`, `CANCELLED` and `REVERSED`. Optional identifiers are `deviceId`, `cardId`, `ipId` and `merchantId`. A higher revision supplies the complete replacement. Scope identifiers across source systems before ingestion and use opaque URL-safe tokens for subjects exposed through the HTTP API.

Flink commits its Kafka outputs with checkpoints. Consumers using `read_committed` see detector records after checkpoint completion. Oracle projection commits database batches before advancing Kafka offsets and applies only new revisions. Oracle stages graph output durably before sending to Kafka. A restart during publication can redeliver the same `(signalId, revision)`. The evaluator should retain the highest revision and honor `active=false`. Retractions of a current observation remove it from the Kafka entity vector. The Oracle history query can still return earlier observations. Use `eventTime`, `truncated`, `scope`, and evidence IDs to interpret an observation. Apply the vector retention policy to each individual observation. The vector retains up to 64 detector and scope combinations and prioritizes recent evidence under its byte budget.

Online windows measure the history of first-observed posted transfers. Corrections can change canonical and graph projections while those observations remain historical. Transactions past the online watermark still reach the canonical and graph topics, with a rejection record for repair. Deduplication is bounded by the Flink retention setting. For longer-horizon revisions, process the affected history with an isolated replay and reconcile the graph projection.

## Build and run

Use Maven with Java 17 or newer. The cluster needs Flink 1.20.5, Kafka brokers with transaction support, and an Oracle AI Database 26ai schema. Use the same supported Java version for the Flink client and cluster runtime.

```bash
mvn verify
```

The optional embedded Flink tests use a local network socket. They exercise lifecycle corrections, RocksDB state, and out-of-order motif matching.

```bash
mvn -pl signal-flink -am -Dtest=LifecycleAndDetectorIT,MotifDataStreamIT -Dsurefire.failIfNoSpecifiedTests=false test
```

**Kafka topics.** Point the provisioning script at an Apache Kafka distribution and an existing broker. Its defaults use 24 partitions and three replicas. These are starting settings for provisioning, and throughput tests determine the production counts.

```bash
export KAFKA_BIN=/path/to/kafka/bin
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
# For an isolated single-broker development environment
KAFKA_PARTITIONS=1 KAFKA_REPLICATION_FACTOR=1 KAFKA_MIN_INSYNC_REPLICAS=1 ops/create-topics.sh
```

Single-broker development needs broker settings `transaction.state.log.replication.factor=1`, `transaction.state.log.min.isr=1` and `offsets.topic.replication.factor=1`. Kafka application clients support uncompressed or gzip records. Set `KAFKA_COMMAND_CONFIG` for Kafka CLI credentials. Pass Flink client settings as `--kafka.<property> <value>` and Spring Boot client settings under `signals.kafka.properties`. Keep credentials in protected deployment configuration.

**Oracle schema.** Run [schema.sql](signal-oracle/src/main/resources/oracle/schema.sql) in the intended application schema. It defines the SQL property graph over Oracle tables. Apply [delivery.sql](signal-oracle/src/main/resources/oracle/delivery.sql) for projection, access and recovery. For customer profiles, apply [customer-profile.sql](signal-oracle/src/main/resources/oracle/customer-profile.sql) next and load effective-dated master data using the [customer model guide](signal-oracle/customer-profile.md). Run [vector-index.sql](signal-oracle/src/main/resources/oracle/vector-index.sql) as well if enabling approximate Oracle vector search. Configure `ORACLE_JDBC_URL`, `ORACLE_USER` and `ORACLE_PASSWORD` in the application environment.

**Flink jobs.** Submit both jobs to your Flink cluster. Give each a durable checkpoint location visible to all task managers. The feature job appends `-features` to the supplied Kafka group and transaction prefix.

```bash
FLINK_JAR=signal-flink/target/signal-flink-1.0.0-SNAPSHOT-job.jar
flink run -d "$FLINK_JAR" --brokers "$KAFKA_BOOTSTRAP_SERVERS" --checkpoints file:///tmp/bankstream-online
flink run -d -c io.bankstream.flink.view.FeatureViewJob "$FLINK_JAR" \
  --brokers "$KAFKA_BOOTSTRAP_SERVERS" --checkpoints file:///tmp/bankstream-features
```

These file paths are for a single-host environment. Set job-specific groups and prefixes via `--group` and `--transaction-prefix` for independent deployments. Tune checkpoint interval and timeout, Kafka transaction timeout, watermark delay and idleness, and Flink job parallelism with [FlinkOptions](signal-flink/src/main/java/io/bankstream/flink/FlinkOptions.java). The `--detectors` flag accepts comma-separated detector names for isolated deployment or testing.

**Spring Boot.** Keep `target/lib/` with the service JAR. The default roles are Kafka projection and read API. The graph worker is opt-in. The same artifact can run with separate role flags on different instances.

```bash
GRAPH_WORKER_ENABLED=true java -jar signal-service/target/signal-service-1.0.0-SNAPSHOT.jar
```

Role switches are `KAFKA_PROJECTION_ENABLED`, `SIGNAL_API_ENABLED`, `SIGNAL_AUDIT_ENABLED` and `GRAPH_WORKER_ENABLED`. Graph workers lease pending seeds and publications. Run independent audit readers for raw records and both signal lanes. Use `KAFKA_PROJECTION_WORKERS`, `KAFKA_PROJECTION_BATCH_SIZE`, and `ORACLE_POOL_SIZE` to tune projection concurrency. Configure graph lookback, settle delay, iteration rounds, and fan-out via [application.properties](signal-service/src/main/resources/application.properties). Set `GRAPH_ANN_ENABLED=true` after provisioning the vector index. The HTTP listener binds to loopback by default.

**Isolated smoke fixture.** After both jobs are running, publish the sample to an isolated one-partition development broker.

```bash
ops/smoke-events.sh | "$KAFKA_BIN/kafka-console-producer.sh" \
  --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" --topic transactions.raw.v1 \
  --property parse.key=true --property "key.separator=$(printf '\t')"
"$KAFKA_BIN/kafka-console-consumer.sh" --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" \
  --topic signals.online.v1 --from-beginning --isolation-level read_committed --timeout-ms 15000
```

The input contains a three-transfer cycle, a relay, inbound fan-in, a duplicate revision and a later event to move the watermark. Check for `CIRCULAR_TRANSFER_3`, `RAPID_RELAY` and `FAN_IN`. After the projection catches up, use an authorized certificate and purpose to query the signal ID from Kafka at `GET /api/v1/signals/{signalId}`.

## Extend the pipeline

- Implement [SignalDetector](signal-flink/src/main/java/io/bankstream/flink/SignalDetector.java) for a streaming algorithm and register it in `META-INF/services/io.bankstream.flink.SignalDetector`. Use a stable detector name and operator UIDs, bound keyed state and intermediate match cardinality, and return the shared Kafka signal envelope with deterministic IDs and evidence.
- Implement [WarmGraphDetector](signal-oracle/src/main/java/io/bankstream/oracle/WarmGraphDetector.java) for Oracle-backed analysis over the existing graph sample. Register it with Java service loading. The outbox uses the seed lineage and signal IDs to stage revisions for independent downstream delivery.
- Use the [OpenAPI contract](docs/openapi.yaml) to generate a client or expose read-only agent tools. The endpoints retrieve an entity’s features, recent signals and bounded neighborhood or a signal by ID. An agent can cite the returned evidence IDs and freshness. Put a remote client behind the organization’s authenticated gateway and enforce authorization there.

## Observability and scale

- **Flink.** Query the cluster dashboard or REST API for checkpoint health, backpressure, watermark progress, state size and per-subtask skew. Operators expose accepted, rejected and late inputs, signals emitted, and detector-specific eviction and approximation counters. The feature job reports invalid signals, ignored updates and family-budget exhaustion. [Flink 1.20 REST API](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/rest_api/)
- **Spring Boot.** Use `/actuator/health/liveness`, `/actuator/health/readiness` and `/actuator/prometheus`. The service records batch latency, event age, projection outcomes, graph analysis time, and outbox counts. Logs are JSON and use record positions or operational metadata. [Prometheus scrape and alert examples](ops/prometheus.yml)
- **End-to-end.** Measure Kafka consumer lag for Flink and Oracle, transaction ingress to committed online output, time to event-time finality, and graph result freshness independently. Size for per-transaction fan-out, hot accounts and identifier hubs, checkpoint I/O, Oracle batch capacity and catch-up during recovery. Size Kafka and Oracle retention for the investigation and replay horizon. Windowed counters use observed activity and graph caps can reduce coverage. The sub-100 ms targets in the input design require workload tests, including the chosen Kafka durability mode.

## Licenses

The selected non-Oracle products are Apache-2.0 projects, including Apache Kafka, Apache Flink, Spring Boot, Log4j, Micrometer and Prometheus. Oracle AI Database, its Graph and Vector capabilities, and the Oracle JDBC driver are the Oracle components. The project keeps the upstream notices of shipped artifacts. Standard Java and upstream distributions include dependencies under other open-source terms, such as OpenJDK, SLF4J and Jakarta Annotations. A strict Apache-2.0-only rule for every transitive component is not met by this stack. [Apache Kafka distribution licenses](https://github.com/apache/kafka/blob/3.9.1/LICENSE-binary)
