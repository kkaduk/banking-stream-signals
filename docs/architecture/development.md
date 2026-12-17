# 3. Development view

[Architecture index](README.md) · [Logical view](logical.md) · [Physical view](physical.md)

The backend is organized as four Java modules in one Maven reactor under `io.bankstream:banking-stream-signals`. The build targets Java 17 and centralizes dependency and plugin versions in the parent POM. The arrows below point from a module to its direct workspace dependency. [Parent POM](../../pom.xml)

```mermaid
flowchart TD
    FL["signal-flink"] --> CT["signal-contracts"]
    SV["signal-service"] --> OR["signal-oracle"]
    OR --> CT
```

## Code and build boundaries

| Module and Java package root | Owned behavior | Artifact and resources |
| --- | --- | --- |
| `signal-contracts` · `io.bankstream.contracts` | Immutable wire records, strict JSON input, validation, versioned topic names. Shared by processing engines and Java integrations. | Library with Jackson. [Build](../../signal-contracts/pom.xml) · [Type catalog](classes-contracts.md) |
| `signal-flink` · `io.bankstream.flink` | Ingress and revision handling, online detectors, Kafka outputs, independent feature assembly. The `detector`, `model`, and `view` packages hold providers, internal data types, and feature code. | Normal JAR and shaded `-job.jar`. The default main class is `SignalPipeline`. Submit the same job artifact with `io.bankstream.flink.view.FeatureViewJob` for the feature deployment. Provides the detector service registration in `META-INF/services`. [Build](../../signal-flink/pom.xml) · [Type catalog](classes-flink.md) |
| `signal-oracle` · `io.bankstream.oracle` | JDBC projection and reads, graph sampling and analytics, outbox, optional vector persistence. Code receives a `DataSource` and uses the Oracle SQL resources. | Library with `oracle/schema.sql`, optional `oracle/vector-index.sql`, and a runtime Oracle JDBC dependency. [Build](../../signal-oracle/pom.xml) · [Type catalog](classes-oracle.md) |
| `signal-service` · `io.bankstream.service` | Spring configuration, projection consumers, scheduled graph work, Kafka publication, HTTP reads and telemetry. | Executable JAR with a manifest classpath pointing to adjacent `lib/`. The dependency plugin populates that folder. Includes properties and Log4j 2 configuration. [Build](../../signal-service/pom.xml) · [Type catalog](classes-service.md) |

Flink 1.20.5, Flink Kafka connector 3.4.0-1.20, Kafka clients 3.9.1, Spring Boot 3.5.16, and Oracle JDBC 23.6.0.24.10 come from the parent version properties. The Flink cluster provides streaming, client, and RocksDB runtime components declared with Maven `provided` scope. The shaded job contains the application and connector dependencies and merges service registrations. Both the Flink job and Spring service exclude optional Zstandard, LZ4, and Snappy Kafka codec libraries. Their supported Kafka records use gzip or no compression. Oracle AI Database runs as a separately provisioned dependency. [Flink packaging](../../signal-flink/pom.xml) · [Service packaging](../../signal-service/pom.xml) · [License scope](../../README.md#licenses)

From the repository root, build and verify the backend reactor with Java 17 or newer.

```bash
mvn -pl signal-flink,signal-service -am verify
```

`-am` adds `signal-contracts` and `signal-oracle` through their dependency paths. Submit the shaded job JAR to Flink and preserve `target/lib/` with the service JAR. Schema and Kafka topic provisioning are explicit deployment steps. [Deployment topology](physical.md) · [Run commands](../../README.md#build-and-run)

## Change an extension point

| Change | Entry point | Compatibility and verification |
| --- | --- | --- |
| Add an online detector | Implement `SignalDetector`. Register the fully qualified provider name in the [service registry](../../signal-flink/src/main/resources/META-INF/services/io.bankstream.flink.SignalDetector). Use a unique detector name for `--detectors` selection. | Consume the canonical eligibility markers and define business-time behavior, keys, state and cap semantics. Emit the shared `KafkaEvent` envelope and deterministic signal IDs with version, time and evidence. Check registration, bounded-state behavior, late arrivals and checkpoint recovery. |
| Add an Oracle graph detector | Implement `WarmGraphDetector`. Supply a Java service registration for the provider on the runtime classpath. `OracleGraphAnalytics` loads it alongside the built-ins and also accepts an explicit provider list for tests. | Work with the existing `GraphSample` and `GraphBounds`. Return findings by subject and algorithm with evidence and coverage. Keep the output identity predictable across retries and seed revisions so the normal outbox can emit targeted retractions. |
| Add a graph seed family | Set `GRAPH_SEED_ALGORITHMS` and reconsider its per-algorithm quota and downstream volume. The default consumes fan-in and rapid relays. | Check that the selected algorithm denotes a suitable starting entity and that its event time is a usable cutoff. Select seed families with a terminating processing path to avoid feeding graph output into a repeating seed cycle. |
| Change a wire contract | Update `signal-contracts`, its JSON tests, consumer code, schema mapping and any affected [OpenAPI](../openapi.yaml) response definitions. | Existing readers reject unknown properties and malformed input. Coordinate compatible producer and consumer rollout or version the topic and record contract when shape or meaning changes. Retained messages and replay tools still need a supported schema. |
| Change Flink state or keying | Inspect named operator UIDs, serializers, state descriptors and the existing checkpoint or savepoint. | Preserve restore compatibility or plan migration and isolated replay. Changing keys or state identity can affect both matching behavior and retained history. |
| Add an integration or agent client | Use read endpoints or the Kafka observation and feature contracts. Keep policy evaluation and tool orchestration at the external consumer. | Expose narrow, authorized operations. Return evidence IDs, observation time, revision and coverage together so a client can trace statements to the underlying signal. |

References for changes include the [Flink catalog and state contracts](classes-flink.md#state-and-recovery-contracts), [shared JSON contract](classes-contracts.md#json), and [Oracle extension interface](classes-oracle.md#warmgraphdetector).

## Verification and test classes

The production type catalogs describe relationships among named Java types. The following test classes exercise their behavior from the relevant module. Tests ending in `IT` use the embedded Flink runtime and are selected explicitly.

| Test type | Responsibility and dependencies |
| --- | --- |
| `JsonContractTest` | Exercises `Json`, `TransactionEvent`, and `Signal`. Verifies a transaction/signal round trip, redacted rejection messages, and rejection of non-finite features. [Source](../../signal-contracts/src/test/java/io/bankstream/contracts/JsonContractTest.java) |
| `KafkaTransactionReaderTest` | Feeds Kafka consumer records into the raw decoder. Checks preserved typed identifiers and rejection metadata without copying the invalid payload. [Source](../../signal-flink/src/test/java/io/bankstream/flink/KafkaTransactionReaderTest.java) |
| `SignalPipelineTest` | Assembles a Flink stream graph to check provider discovery and Kafka sink wiring. [Source](../../signal-flink/src/test/java/io/bankstream/flink/SignalPipelineTest.java) |
| `DistinctSketchTest` | Exercises the exact and approximate regimes of the distinct-neighbor state used by online sketches. [Source](../../signal-flink/src/test/java/io/bankstream/flink/detector/DistinctSketchTest.java) |
| `FeatureViewTest` | Verifies stand-alone feature topology and replacement rules for signal revision, newer evidence and stale retractions. [Source](../../signal-flink/src/test/java/io/bankstream/flink/view/FeatureViewTest.java) |
| `LifecycleAndDetectorIT` | Executes lifecycle and registered detector operators in an embedded Flink job with bounded input and RocksDB state. Asserts revision and reversal handling and expected outputs across the providers. [Source](../../signal-flink/src/test/java/io/bankstream/flink/LifecycleAndDetectorIT.java) |
| `MotifDataStreamIT` | Executes the motif branch in an embedded Flink job. Checks a three-leg cycle whose closing leg arrives ahead of the other legs. [Source](../../signal-flink/src/test/java/io/bankstream/flink/MotifDataStreamIT.java) |
| `OracleGraphAnalyticsTest` | Gives analytics a deterministic in-memory neighborhood reader. Checks target scores and evidence, truncation propagation, inactive seed handling, and extension identity using the shared sample. [Source](../../signal-oracle/src/test/java/io/bankstream/oracle/OracleGraphAnalyticsTest.java) |
| `SignalServiceTest` | Starts a Spring test context and checks that invalid API requests are rejected before JDBC access and that configured Actuator probes and timer buckets are exposed. [Source](../../signal-service/src/test/java/io/bankstream/service/SignalServiceTest.java) |

Run the optional embedded Flink scenarios with a local network socket available.

```bash
mvn -pl signal-flink -am -Dtest=LifecycleAndDetectorIT,MotifDataStreamIT -Dsurefire.failIfNoSpecifiedTests=false test
```

Live Kafka transaction publication, Oracle SQL/PGQ and vector behavior, process restart, and production-scale throughput require checks against a deployed backend. The [scenario view](scenarios.md) describes the evidence to collect at each boundary.
