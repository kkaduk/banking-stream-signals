# How a run moves through the pipeline

[Dashboard reference](dashboard.md) · [Flink detector reference](flink-detectors.md) · [Oracle detector reference](oracle-detectors.md)

The Transaction Stream Lab publishes input and collects evidence from Kafka and the Spring Boot read API. The Flink jobs, Oracle projection, graph worker, and dashboard advance independently. A row in one stage confirms that stage's output. Follow the identifiers across stages to see what happened next.

```mermaid
flowchart TD
    Demo["Dashboard, fixture or uploaded file"] --> Raw["Kafka raw transactions"]
    Raw --> Lifecycle["Flink validation and lifecycle state"]
    Lifecycle --> Rejected["Raw rejection topic"]
    Lifecycle --> Canonical["Canonical transaction topic"]
    Lifecycle --> Edges["Graph edge topic"]
    Lifecycle --> Detectors["Flink detector branches"]
    Detectors --> Online["Online signal topic"]
    Canonical --> Projection["Spring Boot Oracle projection"]
    Edges --> Projection
    Online --> Projection
    Projection --> DB["Oracle tables and SQL property graph"]
    DB --> Worker["Graph worker and Oracle outbox"]
    Worker --> Graph["Graph signal topic"]
    Graph --> Projection
    Online --> Merge["Flink feature-view job"]
    Graph --> Merge
    Merge --> Vectors["Compacted feature vector topic"]
    DB --> API["Read-only Spring Boot API"]
    API --> Capture["Dashboard observation"]
    Canonical --> Capture
    Rejected --> Capture
    Edges --> Capture
    Online --> Capture
    Graph --> Capture
    Vectors --> Capture
```

## 1. Input preparation

The guided scenario has a predictable set of patterns. The generator produces unique posted transfers with a seeded choice of recipients, senders, amounts, and event times. An upload can contain a single transaction revision or one JSON object per line. The demo validates the entire upload before publishing and uses a temporary file for reading the validated records. Use the [dashboard reference](dashboard.md) for input limits, controls, and examples.

| Field | How to interpret it |
| --- | --- |
| `transactionId` and `revision` | Identify a lifecycle occurrence and the version of that occurrence. A revision carries the complete replacement transaction. A repeated or lower revision is stale while the current revision is in Flink state. |
| `senderId` and `receiverId` | Opaque account identifiers. The graph and signals expose them as typed IDs, such as `ACCOUNT:<token>`. |
| `deviceId`, `cardId`, `ipId`, `merchantId` | Optional observed identifiers. Matching identifiers create typed associations. Treat the association as evidence of a shared attribute. |
| `amountMinor` and `currency` | Nonnegative integer amount in the currency's minor unit and a three-letter uppercase currency code. Interpret same-currency amounts together. A value of `1895` in PLN means PLN 18.95. |
| `status` | `AUTHORIZED`, `POSTED`, `DECLINED`, `CANCELLED`, or `REVERSED`. The current revision's status determines whether it contributes an active transfer in the Oracle graph. |
| `eventTime` | Business time in epoch milliseconds. Event-time windows and ordering use this value. The dashboard can run a synthetic clock ahead of wall time for repeated experiments. |

With **Isolate replay and shift event time** on, the demo scopes the transaction and entity identifiers under the run ID and shifts the earliest timestamp to the new pane. It preserves the time intervals, revisions, and relationships. Long or path-unsafe IDs get a stable hashed suffix in that namespace. With isolation off, the submitted IDs and timestamps remain in use. This is useful for showing a retry, an updated revision of a previously submitted payment, or a late historical file. The same IDs can interact with prior state. The broker and demo limit how far the replay and its closing marker can run ahead of wall time. [Transaction contract](../../signal-contracts/src/main/java/io/bankstream/contracts/TransactionEvent.java) · [Replay and routing code](../src/main/java/io/bankstream/demo/StreamRouting.java)

## 2. Kafka publication and partition assignment

The runner first reads the end of each raw partition to find the newest tail timestamp in the demo broker. It records the current end offsets of the output topics before starting publication. This gives the observation window a starting point. The current snapshot is held by the dashboard process and covers its latest run.

- **Published** increments when Kafka acknowledges a submitted record. The producer uses idempotence and `acks=all` and waits for each batch of sends. The requested rate controls pacing, and the displayed producer rate comes from acknowledged count and publisher duration.
- **Kafka partition activity** shows the actual raw destination of acknowledged records. Kafka preserves order within a partition. Flink later repartitions by transaction ID for lifecycle processing and by other keys for detector state. A raw partition number is different from a Flink task, an Oracle graph neighborhood, or a Union-Find shard.
- **Keyed** hashes `transactionId`. Successive revisions of one ID follow the same route with a stable partition count. **Even** rotates generated records through partition IDs. **Skewed** uses a stable hash to send roughly 85% of generated keys to the first partition. **Pinned** sends to the one selected partition. Uploads use keyed routing and the guided fixture sends its submitted events to partition 0.
- **Stop run** asks the runner to stop further publication or observation. Sends already acknowledged remain in Kafka. A partially published run can still write its internal closing markers and produce downstream records.

One partition shows the behavior of a single input lane. For a useful routing comparison, use several partitions and repeat the same seeded workload with different routing choices. **Hotspot** and **Zipf** change which accounts receive payments. They can concentrate Flink or Oracle work even when Kafka acknowledgments look evenly distributed. Increasing the partitions in an existing topic can remap new keyed records. Finish an experiment before changing the partition count. [Demo runner](../src/main/java/io/bankstream/demo/DemoRunner.java) · [Docker guide and partition expansion](../README.md)

### Topic and record keys

| Topic | Kafka key | Record and next reader |
| --- | --- | --- |
| `transactions.raw.v1` | `transactionId` | Transaction revision produced by the demo or another producer. The transaction job reads it. |
| `transactions.decisions.v1` | Transaction ID or invalid record position | Flink disposition and first-post eligibility. The dashboard counts each acknowledged raw position once. |
| `signals.repair.v1` | Stable issue ID | Review interval and reference for lifecycle changes and detector limits. The dashboard samples these in Coverage. |
| `transactions.canonical.v1` | `transactionId` | Accepted revision. The Oracle projection and demo capture read it. |
| `transactions.rejected.v1` | Raw source position | Decode or lateness record. The demo matches its position against the exact offsets acknowledged for the run. |
| `graph.edges.v1` | `edgeId` | Active edge revision or deactivation. The Oracle projection applies it to the property graph tables. |
| `signals.online.v1` | `signalId` | Online observation. Oracle stores it and can treat configured algorithms as seeds. The feature job can incorporate it. |
| `signals.graph.v1` | `signalId` | Oracle graph observation or retraction produced by the outbox relay. The signal projection and feature job both consume it. |
| `signals.features.v1` | `subjectId` | Compacted, scoped feature vector for a typed entity. The dashboard and downstream evaluator can read it. |
| `projection.rejected.v1` | Projection source position | Malformed record seen by the Oracle projection. This is available in Kafka separately from the dashboard's raw rejection count. |

Use the full identifier and revision when tracing a record across topics. Result records follow their own partition keys. Comparing raw input partition 0 with result partition 0 does not identify a lineage. [Topic constants](../../signal-contracts/src/main/java/io/bankstream/contracts/Topics.java) · [Projection subscribers](../../signal-service/src/main/java/io/bankstream/service/KafkaProjection.java)

## 3. Flink validation, canonical revisions, and rejections

The Kafka reader attaches the raw record's topic, partition, and offset as `position`. It validates the JSON contract and checks event time. The raw Kafka reader rejects a null Kafka value, unreadable JSON or invalid fields, and a timestamp beyond its accepted range. For a record with a positive Kafka timestamp, the payload event time can be at most five minutes ahead of that timestamp. The demo explicitly stamps Kafka CreateTime using the payload time.

The lifecycle operator keys state by transaction ID and keeps the latest revision and a flag for whether it has seen a qualifying post online. Its default deduplication retention is 48 hours of processing time, updated on writes. A higher revision is accepted even if its event time is earlier. The watermark then decides event-time eligibility.

| Case | Canonical record | Graph update | Online detector input |
| --- | --- | --- | --- |
| Null or unreadable raw record | None | None | None. The raw rejection contains a reason and source position. |
| Same or lower revision in retained state | None | None | None. The stale or duplicate counter can increase. |
| New revision with event time later than the current watermark | Published | Changes for applicable posted edges | Eligible branches can evaluate it. Most require its first qualifying post. |
| New revision at or before the current watermark | Published | Changes for applicable posted edges | Skipped by online detectors. A `PAST_ONLINE_WATERMARK` rejection is also published. |

Every raw record gets a decision in `transactions.decisions.v1`. Its source position identifies the Kafka record even for invalid input. Check `ACCEPTED`, `DUPLICATE`, `STALE`, `INVALID`, `CONFLICT` and `LATE` separately. The optional split jobs read accepted rows and reuse the first-post flag. A split job can still encounter a later watermark and emit `SPLIT_LATE`. Coverage issues go to `signals.repair.v1`. The dashboard shows both topics in **Coverage**, separately from detector signals.

The demo tracks exact Kafka partition and offset pairs for acknowledged user inputs. This excludes internal closing markers and interleaved producers from decisions, lifecycle issues and rejections. For detector and feature issues without a raw position, the demo uses a matching transaction reference or a typed subject in the run namespace. With replay isolation disabled, original transaction IDs can overlap with other traffic and subject-only notices cannot be reliably attributed. A notice with only opaque hashes can also be unattributable. Use the independent audit for deployment-wide review.

One record can count toward **Canonical** and **Rejected**. A late revision still updates the accepted lifecycle and can change the Oracle graph. A duplicate drops earlier, so the gap between **Published** and **Canonical** can include deduplication, validation failures, or records still in flight. This gap is best interpreted after the closing markers appear and Flink has caught up. [Raw decoder](../../signal-flink/src/main/java/io/bankstream/flink/KafkaTransactionReader.java) · [Lifecycle operator](../../signal-flink/src/main/java/io/bankstream/flink/CanonicalLifecycle.java) · [Flink options](../../signal-flink/src/main/java/io/bankstream/flink/FlinkOptions.java)

### Read event time and the clocks

The online source generates bounded out-of-orderness watermarks with a two-second default and a 15-second idle timeout. A watermark is Flink's progress through event time, derived from source partitions. A slow active partition can hold a window open. Timer-based detectors can emit after the watermark advances, even after the publisher has finished its business records. As windows close, a newly delivered event can be late even if it is valid JSON and was just acknowledged by Kafka. [Flink event-time watermarks](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/event-time/generating_watermarks/)

After publication, the runner sends an internal `AUTHORIZED` closing record at an event-time boundary plus a three-second margin, or later when needed for the previous tail. It writes one marker to each discovered raw partition. The dashboard excludes these internal markers from **Published** and **Canonical** and shows their canonical arrivals separately as watermark-marker progress. The guided fixture's own `watermark` row is part of its 25 submitted events and is counted in that fixture. The marker observations show that those records crossed the lifecycle stage. Downstream detector, projection, and outbox work can still be active.

The demo reads committed Kafka output. Flink's online sink commits its transactional records as part of successful checkpoints. New Compose submissions use a five-second checkpoint interval and a three-minute timeout. A running job retains the settings from its own submission. The browser refresh cadence and the checkpoint interval both affect when a result becomes visible. They are separate from the event's business time and the Oracle worker delay. [Flink Kafka delivery guarantees](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/)

## 4. Graph edges and online signals

A posted revision can emit one directed `TRANSFER` from sender to receiver and up to four typed associations originating at the sender. The associations are `SHARED_DEVICE`, `SHARED_CARD`, `SHARED_IP`, and `SHARED_MERCHANT` when their identifiers are present. Edge identity is stable for the transaction ID and relationship type. A higher revision can replace an edge's endpoint or emit `active=false` for a relationship that the new transaction no longer supplies. A reversal of a posted payment with a device can therefore emit two deactivations. **Graph edges** counts these change records, including revisions to the same edge.

The online branches observe different slices of the eligible stream. Counters, sketches, adjacency, epoch connectivity, and motifs use first qualifying posts. The CEP branch also sees eligible declines. Several detectors can emit for the same payment. A later correction updates the canonical and edge streams, while first-post observations remain in detector history. The detector reference specifies which signals are pane totals, threshold crossings, approximate cardinalities, paths, or bounded graph structure. [Flink detectors](flink-detectors.md)

### Read a signal record

| Field | Use in interpretation |
| --- | --- |
| `algorithm` | Name of the detector and meaning of its feature keys. Interpret each detector separately. |
| `subjectId` | Typed entity the result is about. It can be a receiving account, device, transfer origin, seed, or graph target, depending on the algorithm. |
| `scope` | Optional detector-specific context such as direction, currency, sketch type, or epoch. Compare compatible scopes. |
| `transactionId` | Optional focal transaction. A five-minute aggregate or entity observation may have no single focal transaction. |
| `eventTime` | The observation's business-time cutoff or relevant event time. Use the detector reference to read pane end versus leg time versus graph seed cutoff. |
| `signalId`, `revision`, and `active` | Stable occurrence identifier, version, and validity. Consumers can use `(signalId, revision)` for idempotent application. A newer inactive revision invalidates that occurrence. The built-in online detectors emit active revision 1. Oracle outputs inherit the seed's revision. |
| `features` | Numeric measurements and diagnostics with detector-specific units. The meaning of `150` can be 150 minor units, milliseconds, or a count depending on the key. |
| `evidence` and `truncated` | Supporting IDs and a coverage flag. Evidence often holds transaction IDs and can also contain a related entity ID for a graph finding. A true flag can indicate capped state, sampled evidence, bounded graph work, or an approximation. Use it when ranking confidence or following links. |

Online observations are explanations of behavior such as shared counterparties or rapid movement. Oracle seeds come from known online patterns, so derived graph results inherit their context. The demo exposes signals and materialized features for a downstream evaluator. Fraud classification and payment decisions belong to that separate evaluation stage. [Signal contract](../../signal-contracts/src/main/java/io/bankstream/contracts/Signal.java) · [Online signal factory](../../signal-flink/src/main/java/io/bankstream/flink/SignalOutput.java)

## 5. Oracle projection and graph follow-up

The Spring Boot projection creates separate Kafka consumers for raw values, decisions, coverage issues, canonical transactions, graph edges, online signals and graph signals. It applies the valid batch to Oracle and commits Kafka offsets afterward. A retry can reread a batch. Oracle keys and revision predicates stop replayed updates from replacing newer state. A malformed downstream wire record can go to `projection.rejected.v1`, which is separate from the raw rejection count in the dashboard.

| Oracle data | What it contains |
| --- | --- |
| `bs_source_topic`, `bs_partition_progress`, `bs_delivery` | Source identities, fenced next offsets and physical delivery records, including retries at new positions. |
| `bs_audit_range`, `bs_open_repair_v` | Independently verified intervals and unresolved incidents. Follow the [operating guide](../../docs/architecture/operations.md) before signing off a range. |
| `bs_work_lease`, `bs_graph_assessment` | Current or expired claims and the edge positions required for each completed seed revision. |
| `bs_transaction` | The highest projected revision of each transaction ID and its payload. The canonical Kafka topic carries the accepted revision sequence. |
| `bs_vertex`, `bs_graph_edge`, and `bs_transaction_graph` | Typed endpoints and the highest projected edge revision, exposed to SQL Property Graph queries. The active flag controls query eligibility. |
| `bs_signal_revision` and `bs_signal_current` | Signal payload history keyed by ID and revision, and a projection of the highest revision per ID. The current table also tracks the graph worker's processed seed revision. |
| `bs_graph_outbox` | Durable pending graph outputs and previous output records used when producing retractions. |
| `bs_graph_embedding` | Latest stored vector per subject when Oracle nearest-neighbor search is enabled. |

By default, the worker takes **FAN_IN** and **RAPID_RELAY** seeds after they are projected into Oracle. The demo waits five seconds from the seed's database update and polls on a one-second fixed delay between runs of the worker. After the delay, a worker leases seeds and captures edge end offsets across all partitions. It waits for the committed Oracle projection to reach those positions and for open edge quarantines to clear. Expired claims can be reassigned. A single database read-only transaction provides a consistent view for the bounded traversal. The cutoff filters the business time of the currently projected edge revisions. Query results can therefore change when a higher edge revision replaces the previously projected one. [Oracle projection code](../../signal-service/src/main/java/io/bankstream/service/KafkaProjection.java) · [Demo Compose settings](../compose.yaml) · [Oracle detector reference](oracle-detectors.md)

For an eligible seed, the worker stages graph observations and advances the seed's work revision atomically in Oracle. The outbox relay posts records to Kafka and marks them published after broker acknowledgment. A crash between those actions can deliver an existing ID and revision again. A new seed revision can also retract previously active outputs that no longer appear in its new results. Expect downstream consumers to apply revisions idempotently. Seed IDs and revisions control when the worker reevaluates results. Edge-only changes update the underlying graph, so read existing graph results with their seed cutoff, evidence, and coverage limits. [Graph worker](../../signal-service/src/main/java/io/bankstream/service/GraphWorker.java) · [Oracle store](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java)

## 6. Feature vectors and read API

The independent Flink feature-view job consumes the online and graph signal topics with committed isolation. It groups by typed subject ID and stores one observation per family. The family key is `algorithm` when scope is absent and `algorithm/scope` when scope exists. This lets a subject retain, for example, different currency and direction counters in one vector.

For an existing signal ID, a higher revision replaces the prior version. Across different active occurrences in a family, a newer event time wins, then the higher revision and then the lexicographically smaller ID for equal times. An inactive revision removes the value when it refers to the selected occurrence. The job coalesces updates with a default 100 ms processing-time flush and a default 24-hour processing-time state retention. Kafka transaction visibility follows the feature job's own checkpoint. Expect vector counts to differ from both input event counts and signal counts.

The job retains up to 64 families per subject. It rejects a feature input bigger than 16 KiB and applies a 512 KiB budget to the included signal payloads. The emitted vector can mark `truncated=true` when the family or payload budget limits it. Entries are considered by descending business time, then family name. `asOf` is the maximum stored event time at flush, including a retained inactive entry. Read each nested signal's timestamp to judge its own freshness. `emittedAt` uses processing time and `retentionMillis` describes the configured state retention. The topic is keyed by subject and provisioned as compacted with deletion retention. A processing-time timer republishes after member expiry, including an empty vector for a quiet subject. The last event time remains as the reference for an empty vector. Check event age independently during backlogs or outages. [Feature-view job](../../signal-flink/src/main/java/io/bankstream/flink/view/FeatureViewJob.java) · [Feature assembly rules](../../signal-flink/src/main/java/io/bankstream/flink/view/FeatureView.java) · [Kafka topic provisioning](../../ops/create-topics.sh)

The Oracle read API and the compacted topic provide distinct views of the evidence. The API can return the highest signal revision by ID, the latest revisions by subject, or the newest active observation per detector and scope. The Oracle features endpoint filters inactive occurrences before choosing the newest currently active one, so it can return an older active occurrence when a newer one was retracted. The Flink Kafka vector drops the selected retracted value and waits for another eligible update. These views can legitimately differ in timing and contents.

| API route under `/api/v1` | How to use it |
| --- | --- |
| `/signals/{signalId}` | Check whether the graph signal seen on Kafka has arrived in Oracle and compare the latest revision and active flag. |
| `/entities/{subjectId}/signals` | Read current revisions of multiple occurrences for a subject, including inactive entries. |
| `/entities/{subjectId}/features` | Read the newest active observation in each detector and scope family. |
| `/entities/{subjectId}/neighborhood` | Read active outgoing transfer edges and eligible identifier associations around one entity. Time bounds are epoch milliseconds. The default range is 24 hours, the maximum is seven days, and the result limit is 1–200. `limitReached` means the returned size equals the requested limit. |

The dashboard's Oracle evidence includes a neighborhood sample and a signal lookup it actually observed. The demo asks for at most 20 neighborhood edges and samples one subject. For a guided run this starts from `hub-a`. In a custom run it starts from the first observed posted sender. When the first active graph seed arrives the dashboard queries its subject and clears any prior neighborhood from a different subject. Use subject, timestamp, relationship, and revision together. Look up the wire format and endpoint defaults in the [OpenAPI contract](../../docs/openapi.yaml) and [query controller](../../signal-service/src/main/java/io/bankstream/service/SignalQueryController.java).

### Customer queries after projection

The [Oracle 26ai customer views](../../signal-oracle/customer-profile.md) use the latest canonical transaction projection for event-time attribution. This lookup works independently of edge or signal arrival. Use the full transaction ID and the effective date carried by the replay. A profile starts from today's registry links and adds recent active signal revisions on those instruments. There is no automatic customer master in the lab. Joining today's account owner directly to a historical payment can assign it to the wrong person. See the [five-input investigation](field-guide.md) and [production reconciliation plan](../../docs/architecture/enterprise.md).

## 7. Trace the guided example

Use the source transaction table to locate the suffixes below. The run ID prefix changes on every launch. The examples use `T` for the start of the five-minute business-time pane. Values come from the [fixture definition](../src/main/java/io/bankstream/demo/Scenario.java).

| Trace | Follow it through the dashboard |
| --- | --- |
| **Publication and revision handling** | Find the duplicate `reversal` revision 1. The guided check expects 25 published fixture records and 24 distinct accepted revisions. The later reversal revision 2 is a separate accepted revision. |
| **Decline then post** | A checkout attempt is declined 10 seconds after `T`. A separate posted transfer from the same retry account follows at 15 seconds. Open **Decline followed by a posted transfer** and compare the two evidence IDs. The guided interval is 5,000 ms. |
| **Cycle** | `circle-a-b`, `circle-b-c`, and `circle-c-a` are ordered legs 170, 173, and 176 seconds after `T`. In the cycle finding, `duration_ms` is 6,000. The closing amount of 9,700 minor units divided by the opening 10,000 gives `closing_amount_similarity` of 0.97. |
| **Collection and relay** | Three payers send to `hub-a` in the pane and share an observed device. Later transfers leave the hub. Open **Fan-in**, **Shared identifier**, and **Rapid relay**, and check the recorded subjects and evidence. The first sampled signal for a detector can be another matching observation from the same run. |
| **Edge deactivation** | The posted `reversal` creates an active transfer and device association. Revision 2 deactivates both using the same edge IDs. In **Pipeline**, inspect `active=false`, the higher revision, and the relationship type. The Oracle active neighborhood filter excludes deactivated edges. |
| **Oracle graph and combined output** | Follow a projected fan-in or relay seed to Oracle results such as landmark distance or PageRank. Compare an Oracle signal lookup to the Kafka signal ID and revision. Open the combined vector and expand its nested signals. Check that the selected subject matches and that each family retains its own scope and timestamp. |

The fixture tests exercise 24 canonical revisions, detector coverage, and the reversal in embedded Flink. They also apply Oracle graph analyzers to an in-memory sample built from the emitted edges. The live demo additionally checks the broker, Oracle SQL queries, nearest-neighbor distance when enabled, and the materialized feature stream. [Fixture integration test](../src/test/java/io/bankstream/flink/DemoFixtureIT.java)

## 8. Interpret a partial result or heavy run

| What the dashboard shows | Where to investigate |
| --- | --- |
| **Published** grows while **Canonical** stays at zero | Confirm the transaction job is running. Look at source operators and Kafka partition assignment. Check raw rejections and the next completed checkpoint. |
| **Canonical** grows and an online detector remains quiet | Check transaction status and watermark eligibility, the algorithm's required shape, currency and window, and the corresponding operator. Multi-account thresholds and ordered transfer patterns require multiple eligible observations. |
| Rejection records have `PAST_ONLINE_WATERMARK` | Compare the input event timestamps with the running demo clock. Use isolated replay for a new event-time experiment. Expect canonical and edge outputs even for these late revisions. |
| Flink signals arrive, but Oracle graph observations are missing | Look for a qualifying fan-in or relay seed. Check projection lag, the settle delay, graph worker logs and outbox metrics. Confirm there are active edges in the seed's lookback window. |
| **Oracle nearest-neighbor distance** is missing | Check whether nearest-neighbor search is enabled and whether an earlier or equal-time vector exists for another eligible subject. A first embedding can appear before it has another subject to compare. |
| **Feature vectors** lag | Open the separate feature-view job. Its source consumes both signal topics and its own checkpoints control the visibility of its outputs. A vector can contain only one lane while an Oracle seed is still processing. |
| Partition publication looks even while operators are backpressured | Compare recipient distribution and Flink grouping keys. Many records involving one hub can concentrate detector or graph work after the stream repartitions. Job operator counters are cumulative across runs and can reset on job restart or recovery. |

For a custom run, the dashboard completes its bounded capture after closing markers arrive and output counts stay quiet for 15 seconds, or ends at the observation deadline if processing is still in flight. If an active fan-in or rapid relay arrived, capture also waits for a graph result. The two-hub example requires the graph checks described in the [dashboard reference](dashboard.md#oracle-graph). The default deadline is 360 seconds after publication and closing markers. Absence of a sample means no matching evidence was captured during that observation. Kafka and Oracle processing can continue after the dashboard stops watching. Use the guided scenario to check design expectations and controlled synthetic workloads to compare observed behavior. [Capture loop](../src/main/java/io/bankstream/demo/DemoRunner.java) · [Observation rules](../src/main/java/io/bankstream/demo/DemoEvidence.java)
