# Banking stream signals demo

Run the transaction pipeline on one development machine and inspect the evidence each detector produces. Run the guided scenario, generate custom traffic, or upload transaction data. The dashboard reads committed Kafka records and calls the Spring Boot API to verify Oracle.

## User and detector documentation

| Guide | What it covers |
| --- | --- |
| [Dashboard field guide](docs/field-guide.md) | Five-record replay, expected counts, decision rules, downstream effects and discrepancy diagnosis |
| [Dashboard reference](docs/dashboard.md) | Every input control, preset, counter, tab, status, dialog, and sample table |
| [Processing walkthrough](docs/pipeline.md) | Kafka publication, Flink lifecycle and event time, Oracle projection, feature assembly, and a worked guided run |
| [Flink detector reference](docs/flink-detectors.md) | Online algorithms, triggers, windows, feature keys, evidence, and downstream use |
| [Oracle detector reference](docs/oracle-detectors.md) | Graph sampling, every graph signal, scoring, vector search, outbox, and interpretation |

## Deploy with Docker Compose

Use Java 17 or newer, Maven, and Docker with the Compose v2 plugin. Allow about 8 GB of container memory for the local stack and disk space for the Oracle image and persistent volumes. The stack uses Apache Kafka 3.9.1, Apache Flink 1.20.5, and the Oracle Graph Quickstart image. Use a build with Oracle AI Database 26ai for SQL property graph and vector search. [Kafka Docker guide](https://kafka.apache.org/39/getting-started/docker/) · [Flink image tags](https://hub.docker.com/r/apache/flink/tags?name=1.20.5) · [Oracle AI Database Free](https://www.oracle.com/database/free/get-started/)

From the repository root, build the JARs and runtime images. Execute each setup stage after the previous one completes.

```bash
mvn verify &&
docker compose -f signal-demo/compose.yaml build &&
docker compose -f signal-demo/compose.yaml up -d --wait --wait-timeout 360 kafka oracle jobmanager taskmanager &&
docker compose -f signal-demo/compose.yaml run --rm kafka-init &&
docker compose -f signal-demo/compose.yaml exec -T --user oracle oracle bash /demo/init.sh --local &&
docker compose -f signal-demo/compose.yaml run --rm flink-submit &&
docker compose -f signal-demo/compose.yaml up -d --wait signal-service demo
```

`kafka-init` creates missing application topics with six partitions by default. The schema initializer uses the Oracle container's `oracle` OS user for local SYSDBA access, then connects as `signal_app` to install the schema and test a property graph query. `flink-submit` starts the detector and feature-view jobs. The demo also installs the [customer profile views](../signal-oracle/customer-profile.md). The Oracle port is published on all host interfaces by default. Compose enables the independent audit and disables the production certificate gate for the isolated demo only. The [operations guide](../docs/architecture/operations.md) covers upgrades of retained volumes and historical decision gaps. Keep the demo credentials and single-broker settings within this local environment. [Oracle local OS authentication](https://docs.oracle.com/en/database/oracle/oracle-database/26/xeinl/connecting-to-oracle-ai-database-free.html)

The default setup skips HNSW index creation. Oracle returns exact nearest-neighbor results for the small demo data set when an applicable vector index is unavailable. The demo still verifies the returned cosine distance. [Oracle SELECT reference](https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/SELECT.html)

### Update the dashboard on a running stack

If Kafka, Flink, Oracle and the Spring Boot service are already running, rebuild and restart only the dashboard. Its settings use the broker's existing raw partition count.

```bash
mvn verify &&
docker compose -f signal-demo/compose.yaml build demo &&
docker compose -f signal-demo/compose.yaml up -d --wait --no-deps demo
```

To try multiple partitions on an older stack, expand the raw topic using the commands under **Operate the local stack**.

### Resume after an Oracle initialization error

If initialization stopped while configuring vector memory, creating the work-queue index, or creating `bs_graph_outbox`, rerun the Oracle setup step with the updated files. The initializer applies the `CREATE SEQUENCE` grant for the outbox identity column even when `signal_app` already exists. It preserves objects already created in the existing Oracle volume. If Flink already returned two job IDs, those jobs can continue using the existing Kafka topics. [Oracle identity columns](https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/CREATE-TABLE.html)

If the separate `oracle-init` container reported `ORA-01017` on its SYS login, the local initializer below uses OS authentication inside the running database container. The first `up` applies the setup file mounts to an existing container while retaining its database volume.

```bash
docker compose -f signal-demo/compose.yaml up -d --wait --wait-timeout 360 oracle &&
docker compose -f signal-demo/compose.yaml exec -T --user oracle oracle bash /demo/init.sh --local &&
docker compose -f signal-demo/compose.yaml run --rm kafka-init &&
docker compose -f signal-demo/compose.yaml run --rm flink-submit &&
docker compose -f signal-demo/compose.yaml up -d --wait signal-service demo
```

The separate `oracle-init` service still supports deployments where the configured administrator password can authenticate as SYS over TCP.

### Recover a locked Oracle application account

If `signal-service` reports `ORA-28000`, stop its connection retries before unlocking `SIGNAL_APP`. Run the following from the project root using the same Compose settings as the demo. The local repair sets the password to `DEMO_ORACLE_APP_PASSWORD` in the Oracle container, unlocks the account in `FREEPDB1`, and verifies an application login. The schema initializer then completes any setup interrupted by the login failure. [Oracle account-lock error](https://docs.oracle.com/en/error-help/db/ora-28000/)

```bash
docker compose -f signal-demo/compose.yaml stop signal-service &&
docker compose -f signal-demo/compose.yaml up -d --wait --wait-timeout 360 oracle &&
docker compose -f signal-demo/compose.yaml exec -T --user oracle oracle \
  bash /demo/init.sh --local repair-app-login &&
docker compose -f signal-demo/compose.yaml exec -T --user oracle oracle \
  bash /demo/init.sh --local &&
docker compose -f signal-demo/compose.yaml up -d --wait signal-service demo
```

In SQL Developer, update any saved password for `SIGNAL_APP` to match the demo setting. The repair preserves Oracle rows, Kafka topics, and Flink checkpoints.

### Recover from a Graph Quickstart startup failure

Graph Quickstart uses Oracle Database Free Lite. Oracle calls for separate data volumes for the Full and Lite images. The default `bankstream-demo_oracle-quickstart-data` volume gives Quickstart a fresh database and preserves the earlier `bankstream-demo_oracle-data` volume. The existing Kafka topics and Flink checkpoints remain available. On a new Oracle database, the projection starts from the earliest retained Kafka offsets. [Oracle Graph Quickstart](https://docs.oracle.com/en/database/oracle/property-graph/26.4/spgdg/running-oracle-graph-quickstart-container-image.html) · [Oracle Full and Lite volume guidance](https://container-registry.oracle.com/ords/ocr/ba/database/free)

If Oracle startup fails with `ORA-00600` and `libshpkavx2.so` after switching from Full, recreate the Oracle container with the new default volume and initialize the demo schema after it becomes healthy.

```bash
docker compose -f signal-demo/compose.yaml up -d --force-recreate --wait --wait-timeout 360 oracle &&
docker compose -f signal-demo/compose.yaml exec -T --user oracle oracle bash /demo/init.sh --local &&
docker compose -f signal-demo/compose.yaml run --rm kafka-init &&
docker compose -f signal-demo/compose.yaml run --rm flink-submit &&
docker compose -f signal-demo/compose.yaml up -d --wait signal-service demo
```

If the library error also occurs on the dedicated Quickstart volume, use the previously working Full image tag or digest together with its original volume. Keep both overrides set for Oracle startup and schema initialization. For the default Compose project, the original volume is `bankstream-demo_oracle-data`.

### Enable an HNSW index

The optional HNSW path uses an Oracle vector pool configured at startup. Run `prepare-vector` to configure the demo instance if its pool is disabled. Restart Oracle if the command reports that it saved the setting, then wait for Oracle to become healthy before installing the index. [Oracle vector memory configuration](https://docs.oracle.com/en/database/oracle/oracle-database/26/vecse/size-vector-pool.html)

```bash
docker compose -f signal-demo/compose.yaml exec -T --user oracle oracle bash /demo/init.sh --local prepare-vector
# If the vector pool setting was saved, apply it on restart.
docker compose -f signal-demo/compose.yaml restart oracle
docker compose -f signal-demo/compose.yaml up -d --wait --wait-timeout 360 oracle
docker compose -f signal-demo/compose.yaml exec -T --user oracle -e DEMO_ENABLE_HNSW_INDEX=true \
  oracle bash /demo/init.sh --local
```

## Recover missing Oracle graph results

If the guided run shows **Fan-in** or **Rapid relay**, but no stored edges or graph signals, open **Oracle graph**. A successful readiness probe confirms connectivity. Check **Edges written** and **Online written** for actual Oracle writes. If retries rise while writes stay at zero, inspect the service logs for the projection topic, phase and JDBC error code. Repeating the scenario adds work to the same queue.

After updating the Oracle projection code, rebuild both the service and dashboard. Run from the repository root with the same Compose credentials used for Oracle. The following preserves the Kafka, Flink, and Oracle volumes and leaves the running Flink jobs in place.

```bash
mvn verify &&
docker compose -f signal-demo/compose.yaml build signal-service demo &&
docker compose -f signal-demo/compose.yaml up -d --no-deps --wait --wait-timeout 150 signal-service &&
docker compose -f signal-demo/compose.yaml up -d --no-deps --wait demo
```

An older service image can resume with smaller batches by setting `DEMO_PROJECTION_BATCH_SIZE=5` when recreating `signal-service`. Confirm that your shell or Compose environment still supplies the current Oracle password before recreating any service. On `ORA-28000`, follow [account recovery](#recover-a-locked-oracle-application-account).

Check progress twice, a few seconds apart. The counters cover all runs since service startup. The projection resumes at its stored offsets, so older events may arrive first.

```bash
curl -fsS http://127.0.0.1:8086/actuator/prometheus |
  grep -E '^bank_signals_(projection_(lag|records_total|retries_total).*(graph.edges.v1|signals.online.v1|signals.graph.v1)|graph_.*_total)'
docker compose -f signal-demo/compose.yaml logs --since 2m --no-color signal-service |
  grep -E 'Projection retry|Graph worker retry|Seed will be retried' | tail -15
```

### Run the Oracle graph example

Choose **Oracle graph → Run graph example** after the service can write edges and online signals. This publishes 14 synthetic transfers through Kafka and Flink, with three senders and three recipients per hub plus one onward transfer from each group. Watch **Fan in** and **Rapid relays** first. Then check **Sampled edges**, **Graph signals** and the individual algorithms. The dashboard reads live results only. The five-input revision example in Coverage cannot trigger graph analysis.

If **Oracle signal lookup** is the only outstanding requirement, leave the dashboard on **Confirming storage**. After Kafka capture closes, the web demo retries the read every 15 seconds for up to an hour. It sends no additional payments. Starting another run or restarting the dashboard replaces this check.

## Update an existing demo dashboard

If both Flink jobs and the service already run the backend with decision and repair topics, rebuild just the demo from the repository root. Finish any active run first. Restarting the dashboard clears its current sample.

```bash
mvn -pl signal-demo -am verify &&
docker compose -f signal-demo/compose.yaml up -d --build --no-deps --wait demo
```

If only the new checks remain empty, verify the running Flink job emits `transactions.decisions.v1` and `signals.repair.v1`. The submission script skips active jobs with the same name. Follow the [upgrade guide](../docs/architecture/operations.md) for older deployments.

## Run and present the scenario

1. Open the [demo dashboard](http://localhost:8082) and run the guided scenario. It publishes 25 synthetic lifecycle events and expects 24 canonical revisions after deduplication. In the **Flink** tab, open **Three-transfer cycle** to show the three transaction IDs and the timing and amount metrics.
2. Select **Fan-in** and **Shared identifier** to show the hubs and the device shared by three payers. **Decline followed by a posted transfer** demonstrates event-time sequence matching. The **Two-hop neighborhood sketch** and **Time-bucketed Union-Find** show bounded graph evidence computed in Flink.
3. Open **Oracle graph** to inspect taint, landmarks, personalized PageRank, temporal community labels, and structural embeddings. **Oracle nearest-neighbor distance** checks for a distance returned by the vector query. The two hubs provide comparable structures for the search.
4. Open **Pipeline** to inspect the reversal’s transfer and device edge deactivations, the neighborhood returned by Oracle, the persisted graph signal, and a Kafka feature vector containing both online and Oracle evidence. The **Input transaction sample** panel shows the fixture that drove the results.
5. Open **Coverage**. Find the duplicate among 25 input decisions and the 15-second correction interval for the reversal. Compare the 21 first posts with the 24 accepted revisions. The independent audit reports across all runs.

With nearest-neighbor search enabled, the runner expects **27 checks**. This includes ten Flink signal types, the two-hop sketch, eight Oracle signal types, the nearest-neighbor distance, five pipeline checks and two coverage checks. With the distance check disabled, it expects 26. Use [Flink jobs](http://localhost:8081) to show the detector DAG and checkpoint progress and [service metrics](http://localhost:8086/actuator/prometheus) to inspect projection and graph processing.

### Demonstrate a conflicting payment

Choose **Coverage → Run revision example**. This publishes [five revisions and retries](src/main/resources/web/revisions.jsonl) through isolated JSON Lines replay. Open **Input decisions** and compare the two different amounts at revision 1. Flink retains the first amount, flags the conflict and accepts the reversal at revision 2. Expect two canonical revisions, one first post, one duplicate, one conflict and one stale submission. **Coverage issues** shows the conflict and correction. **Pipeline → Graph edge projection** shows the transfer and its deactivation. This small example has no graph seed.

### Generate a workload

Select the generator, set the event count, account population and seed, and choose a traffic distribution. Uniform spreads activity across accounts. Zipf traffic favors highly ranked recipients while keeping a long tail. Hotspot directs most payments to the first one percent of recipients, and burst traffic groups activity into a short event-time interval. Retry a run with the same seed and parameters to get the same generated relationships and amounts under a fresh run ID.

Choose Kafka routing independently of the traffic distribution. Keyed routing hashes the transaction ID. Even routing spreads new transactions across the available partitions. Skewed routing sends about 85 percent to one partition. Pinned routing sends all records to a selected partition. The guided scenario sends its transactions to partition zero for a predictable walkthrough, with end-of-run markers advancing event-time progress across the source partitions.

The generator accepts up to 1,000,000 transactions, 2 to 100,000 accounts, and a requested rate of up to 100,000 transactions per second. A rate of zero publishes without pacing. These are input limits. The achieved rate depends on your broker, host and pipeline. For a useful comparison, start with a small run, increase the volume, and compare the published partition counts and observed downstream counts. Keep an eye on checkpoint completion, backlog and database projection lag under heavy load.

### Upload transaction data

Paste one JSON transaction, select a single JSON file, or upload JSON Lines with one transaction object per line. File limits are 250,000 records and 64 MiB, with up to 64 KiB per transaction. The JSON uses the [TransactionEvent contract](../signal-contracts/src/main/java/io/bankstream/contracts/TransactionEvent.java). Each amount is an integer in the currency's minor unit and `eventTime` is an epoch millisecond timestamp. Higher revisions for the same `transactionId` replace earlier revisions.

```json
{"transactionId":"payment-001","revision":1,"eventTime":1767225600000,"senderId":"account-a","receiverId":"account-b","amountMinor":1895,"currency":"PLN","status":"POSTED"}
```

Isolated replay is enabled by default. It scopes imported identifiers to the run and translates event time while preserving the original time intervals, so you can run the same file twice against the same broker. To preserve original IDs and timestamps, turn off isolated replay. Original timestamps may be older than Flink's current watermark, and original identifiers can interact with prior state. The broker allows event times up to one day ahead of wall time, so long historical spans may need to be split across runs. Use an isolated demo stack for comparisons.

### Read the observation tabs

- **Overview** shows publication progress, workload settings and broker partition distribution. Compare the configured distribution with the records actually sent to each partition.
- **Flink** shows detector evidence from the committed online signals stream. Open an observation to inspect its evidence and interpretation, or open a Flink job to see cumulative operator metrics. These job counters cover all runs on that deployment. Event-time windows emit after their watermark advances. [Flink monitoring API](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/rest_api/)
- **Pipeline** shows how published inputs flow into canonical records, graph edges and combined features. Deduplication, deactivation records and one-to-many signal generation can make counts differ by stage.
- **Coverage** shows Flink decisions and coverage issues for this run. The separate audit panel shows the last scan, remaining offsets and open issues for the deployment.
- **Oracle graph** shows graph worker counters across runs and warm results produced after the graph worker has sampled projected edges. Each result depends on a qualifying upstream seed and the configured graph limits.

The guided scenario checks for a known set of outputs. Each custom run shows the evidence it actually produces. A custom distribution or file can legitimately produce few or no matches for a detector. The dashboard keeps bounded samples and counts. Use **Stop** to interrupt publishing or observation. Previously acknowledged transactions remain in Kafka.

Use the CLI for a terminal demo. It prints each check and sample signals and exits unsuccessfully if a check is missing. Run the CLI or dashboard one at a time against the same broker.

```bash
docker compose -f signal-demo/compose.yaml exec -T demo java -jar /app/signal-demo.jar run
```

The fixture uses synthetic Kafka CreateTime timestamps. Each run takes the next available event-time pane, so the final watermark closes the windows without a five-minute wait. Repeat sequential runs with the same Docker volumes. The fixture command prints fresh JSON Lines without connecting to Kafka.

```bash
java -jar signal-demo/target/signal-demo-1.0.0-SNAPSHOT.jar fixtures
```

### Kafka acknowledgments with no downstream results

The published count shows Kafka acknowledgments. After resuming an interrupted deployment or upgrading an existing broker, run both setup steps before starting a new guided scenario. `kafka-init` creates missing topics, including `transactions.decisions.v1` and `signals.repair.v1`. `flink-submit` submits missing demo jobs and skips active jobs of the same name.

```bash
docker compose -f signal-demo/compose.yaml run --rm kafka-init &&
docker compose -f signal-demo/compose.yaml run --rm flink-submit &&
docker compose -f signal-demo/compose.yaml exec -T jobmanager \
  /opt/flink/bin/flink list -m jobmanager:8081
```

Wait for `bankstream-transaction-signals` and `bankstream-feature-view` to show `RUNNING`. Start a fresh guided run. If it produces no canonical records, inspect the Flink job exceptions and checkpoint status. If it produces canonical records but Oracle stays empty, inspect `signal-service` logs and confirm its configured `SIGNAL_APP` login works in `FREEPDB1`.

In `FREEPDB1`, the current projection archives raw Kafka input in `SIGNAL_APP.BS_DELIVERY` independently of Flink. `SIGNAL_APP.BS_TRANSACTION` contains the projection of canonical Flink output. Checking both distinguishes a projection failure from a delay or failure in canonical processing.

## Operate the local stack

| Setting | Default or use |
| --- | --- |
| `DEMO_ENABLE_ANN` | `true`. Enables the application's Oracle nearest-neighbor query and the matching demo check. Set `false` before starting the service and dashboard for an embedding-only demo. |
| `DEMO_ENABLE_HNSW_INDEX` | `false`. Pass `-e DEMO_ENABLE_HNSW_INDEX=true` to the initializer's `docker compose exec` command after enabling the vector pool. |
| `DEMO_ORACLE_IMAGE` | `container-registry.oracle.com/database/graph-quickstart:latest`. Pin a suitable build for your platform and verify the database version. |
| `DEMO_ORACLE_DATA_VOLUME` | Defaults to `<project>_oracle-quickstart-data`. Pair an explicit volume with the image variant that created it. |
| `DEMO_ORACLE_BIND_IP` | `0.0.0.0` by default. Set `127.0.0.1` for local-only Oracle access. |
| `DEMO_ORACLE_ADMIN_PASSWORD`, `DEMO_ORACLE_APP_PASSWORD` | Local demo defaults are in [compose.yaml](compose.yaml). Set overrides before starting Oracle with a new volume. |
| `DEMO_PORT`, `DEMO_SERVICE_PORT`, `DEMO_FLINK_PORT` | Default host ports are 8082, 8086, and 8081. |
| `DEMO_KAFKA_PORT`, `DEMO_ORACLE_PORT` | Default host ports are 9092 and 1521. |
| `DEMO_KAFKA_HEAP_OPTS` | `-Xms512m -Xmx2g`. Export an override or set it in the Compose environment file if Kafka needs more heap to load retained broker state. |
| `DEMO_WAIT_SECONDS` | 360 seconds to collect evidence after publication. Increase it on a slow development machine. |
| `DEMO_KAFKA_PARTITIONS` | Six partitions for newly created demo topics and the target count for explicit raw topic expansion. |
| `DEMO_CHECKPOINT_INTERVAL_MS`, `DEMO_CHECKPOINT_TIMEOUT_MS`, `DEMO_TRANSACTION_TIMEOUT_MS` | 5,000, 180,000 and 600,000 ms on new Flink submissions. Existing jobs keep their settings. The submitter skips active job names. |
| `DEMO_FLINK_PARALLELISM` | Two slots per new job. Existing jobs keep their submitted parallelism. |
| `DEMO_FLINK_SLOTS`, `DEMO_FLINK_TM_MEMORY` | Four task slots and 1728m per TaskManager. Allocate at least twice the configured job parallelism across TaskManagers so both demo jobs can run. Increase memory when allocating more slots. |
| `DEMO_PROJECTION_WORKERS`, `DEMO_PROJECTION_BATCH_SIZE`, `DEMO_ORACLE_POOL_SIZE` | One worker per projection topic, five records per poll and eight database connections. The small default limits the size of JSON batches sent to Oracle Free. Increase it after validating the service against your database and payload sizes. These affect Oracle catch-up under load. |

### Recover from Kafka heap exhaustion

If Kafka logs `java.lang.OutOfMemoryError: Java heap space` while loading transaction state, recreate the broker with the updated heap setting. Compose reuses the existing Kafka volume. Start the projection service and dashboard after Kafka is healthy. [Docker Compose restart and volume behavior](https://docs.docker.com/reference/cli/docker/compose/up/)

```bash
docker compose -f signal-demo/compose.yaml up -d --wait --wait-timeout 180 kafka &&
docker compose -f signal-demo/compose.yaml up -d --wait --wait-timeout 150 signal-service demo
```

### Expand a running demo from one Kafka partition

Finish current runs and pause any producers that write to the demo topic. Then explicitly expand the raw transaction topic on the existing Kafka volume. Kafka's default key-to-partition mapping can change for later records, and existing records stay on their original partitions. [Apache Kafka partition operations](https://github.com/apache/kafka/blob/trunk/docs/operations/basic-kafka-operations.md)

```bash
DEMO_KAFKA_PARTITIONS=6 docker compose -f signal-demo/compose.yaml run --rm kafka-init expand-raw
```

Wait for the running Flink source to discover the new partitions before starting a workload. Newly submitted demo jobs check every 10 seconds. Older running jobs can take up to five minutes. The command keeps result topic partition counts and existing Flink state. For a benchmark with more partitions in the downstream topics as well, start a fresh Compose project so `kafka-init` can create those topics with the requested count. [Flink partition discovery](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/)

If a check is missing, use the matching service logs. An empty Flink lane usually means the detector job is still starting or needs submission. Oracle graph results follow committed online signals and the graph worker’s settle delay. If only the nearest-neighbor check is missing, inspect the graph worker logs for vector query failures. A failed or partial run leaves its collected output visible for inspection.

```bash
docker compose -f signal-demo/compose.yaml ps
docker compose -f signal-demo/compose.yaml logs --tail 100 jobmanager taskmanager signal-service demo
docker compose -f signal-demo/compose.yaml down
```

`down` stops the demo and preserves Kafka, Oracle, and checkpoint volumes. For a fresh isolated deployment, use a different Compose project name consistently across the commands and choose unused host ports.

## Verify the fixture without Docker

The opt-in test runs the exact fixture through the registered Flink detectors in an embedded MiniCluster, then applies the graph analyzers to the resulting edge sample. It uses a loopback socket. It covers the algorithms and fixture independently of the Docker images, Oracle SQL, and live ANN execution.

```bash
mvn -pl signal-demo -am -Dtest=DemoFixtureIT -Dsurefire.failIfNoSpecifiedTests=false test
```
