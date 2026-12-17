# Banking stream signals demo

Run the transaction pipeline on one development machine and inspect the evidence each detector produces. The scenario sends 25 synthetic lifecycle events to Kafka. Flink should persist 24 canonical revisions after deduplication. The dashboard reads committed Kafka records and calls the Spring Boot API to verify Oracle. It marks missing outputs if the observation deadline expires.

## Deploy with Docker Compose

Use Java 17 or newer, Maven, and Docker with the Compose v2 plugin. Allow about 8 GB of container memory for the local stack and disk space for the Oracle image and persistent volumes. The stack uses Apache Kafka 3.9.1, Apache Flink 1.20.5, and the full Oracle AI Database 26ai Free image. The full image is used for SQL property graph and vector search. [Kafka Docker guide](https://kafka.apache.org/39/getting-started/docker/) · [Flink image tags](https://hub.docker.com/r/apache/flink/tags?name=1.20.5) · [Oracle AI Database Free](https://www.oracle.com/database/free/get-started/)

From the repository root, build the JARs and runtime images. Execute each setup stage after the previous one completes.

```bash
mvn verify &&
docker compose -f signal-demo/compose.yaml build &&
docker compose -f signal-demo/compose.yaml up -d --wait --wait-timeout 360 kafka oracle jobmanager taskmanager &&
docker compose -f signal-demo/compose.yaml run --rm kafka-init &&
docker compose -f signal-demo/compose.yaml run --rm oracle-init &&
docker compose -f signal-demo/compose.yaml run --rm flink-submit &&
docker compose -f signal-demo/compose.yaml up -d --wait signal-service demo
```

`kafka-init` creates the application topics. `oracle-init` creates the demo schema and checks a SQL property graph query. `flink-submit` starts the detector and feature-view jobs. The Docker file binds host ports to loopback. Keep the demo credentials and single-broker settings within this local environment.

The default setup skips HNSW index creation. Oracle returns exact nearest-neighbor results for the small demo data set when an applicable vector index is unavailable. The demo still verifies the returned cosine distance. [Oracle SELECT reference](https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/SELECT.html)

### Resume after an Oracle initialization error

If initialization stopped while configuring vector memory, creating the work-queue index, or creating `bs_graph_outbox`, rerun the Oracle setup step with the updated files. The initializer applies the `CREATE SEQUENCE` grant for the outbox identity column even when `signal_app` already exists. It preserves objects already created in the existing Oracle volume. If Flink already returned two job IDs, those jobs can continue using the existing Kafka topics. [Oracle identity columns](https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/CREATE-TABLE.html)

```bash
docker compose -f signal-demo/compose.yaml run --rm oracle-init &&
docker compose -f signal-demo/compose.yaml up -d --wait signal-service demo
```

### Enable an HNSW index

The optional HNSW path uses an Oracle vector pool configured at startup. Run `prepare-vector` to configure the demo instance if its pool is disabled. Restart Oracle if the command reports that it saved the setting, then wait for Oracle to become healthy before installing the index. [Oracle vector memory configuration](https://docs.oracle.com/en/database/oracle/oracle-database/26/vecse/size-vector-pool.html)

```bash
docker compose -f signal-demo/compose.yaml run --rm oracle-init prepare-vector
# If the vector pool setting was saved, apply it on restart.
docker compose -f signal-demo/compose.yaml restart oracle
docker compose -f signal-demo/compose.yaml up -d --wait --wait-timeout 360 oracle
DEMO_ENABLE_HNSW_INDEX=true docker compose -f signal-demo/compose.yaml run --rm oracle-init
```

## Run and present the scenario

1. Open the [demo dashboard](http://localhost:8082) and choose **Run scenario**. Watch the published and canonical counts. In the **Flink** tab, open **Three-transfer cycle** to show the three transaction IDs and the timing and amount metrics.
2. Select **Fan-in** and **Shared identifier** to show the hubs and the device shared by three payers. **Decline followed by a posted transfer** demonstrates event-time sequence matching. The **Two-hop neighborhood sketch** and **Time-bucketed Union-Find** show bounded graph evidence computed in Flink.
3. Open **Oracle graph** to inspect taint, landmarks, personalized PageRank, temporal community labels, and structural embeddings. **Oracle nearest-neighbor distance** checks for a distance returned by the vector query. The two hubs provide comparable structures for the search.
4. Open **Pipeline** to inspect the reversal’s transfer and device edge deactivations, the neighborhood returned by Oracle, the persisted graph signal, and a Kafka feature vector containing both online and Oracle evidence. The **Synthetic input transactions** panel shows the fixture that drove the results.

With nearest-neighbor search enabled, the runner expects **25 checks**. This includes ten Flink signal types, the two-hop sketch, eight Oracle signal types, the nearest-neighbor distance, and five pipeline checks. With the distance check disabled, it expects 24. Use [Flink jobs](http://localhost:8081) to show the detector DAG and checkpoint progress and [service metrics](http://localhost:8086/actuator/prometheus) to inspect projection and graph processing.

Use the CLI for a terminal demo. It prints each check and sample signals and exits unsuccessfully if a check is missing. Run the CLI or dashboard one at a time against the same broker.

```bash
docker compose -f signal-demo/compose.yaml exec -T demo java -jar /app/signal-demo.jar run
```

The fixture uses synthetic Kafka CreateTime timestamps. Each run takes the next available event-time pane, so the final watermark closes the windows without a five-minute wait. Repeat sequential runs with the same Docker volumes. The fixture command prints fresh JSON Lines without connecting to Kafka.

```bash
java -jar signal-demo/target/signal-demo-1.0.0-SNAPSHOT.jar fixtures
```

## Operate the local stack

| Setting | Default or use |
| --- | --- |
| `DEMO_ENABLE_ANN` | `true`. Enables the application's Oracle nearest-neighbor query and the matching demo check. Set `false` before starting the service and dashboard for an embedding-only demo. |
| `DEMO_ENABLE_HNSW_INDEX` | `false`. Set `true` for `oracle-init` after enabling the vector pool to install an HNSW index. |
| `DEMO_ORACLE_IMAGE` | `container-registry.oracle.com/database/free:latest`. Choose a published full 26ai tag to pin a specific build. |
| `DEMO_ORACLE_ADMIN_PASSWORD`, `DEMO_ORACLE_APP_PASSWORD` | Local demo defaults are in [compose.yaml](compose.yaml). Set overrides before starting Oracle with a new volume. |
| `DEMO_PORT`, `DEMO_SERVICE_PORT`, `DEMO_FLINK_PORT` | Default host ports are 8082, 8086, and 8081. |
| `DEMO_KAFKA_PORT`, `DEMO_ORACLE_PORT` | Default host ports are 9092 and 1521. |
| `DEMO_WAIT_SECONDS` | 180 seconds to collect evidence after publication. Increase it on a slow development machine. |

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
