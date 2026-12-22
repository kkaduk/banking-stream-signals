# Transaction Stream Lab dashboard guide

Open the [Transaction Stream Lab](http://localhost:8082) after starting the demo stack. Use **Run guided scenario** to see a known set of results, then use **Transaction input** to compare your own workloads. The dashboard observes Kafka records and queries the deployed Flink and Oracle-backed services. Every run has its own capture period and the dashboard displays the latest run. [Demo setup](../README.md) · [Pipeline and downstream guide](pipeline.md)

For a worked run with a downloadable input, expected outputs and an algorithm-by-algorithm explanation, start with the [dashboard field guide](field-guide.md). The [new customer views](../../signal-oracle/customer-profile.md) are available through Oracle SQL separately from this run display.

## Header and run controls

| UI element | What it does or shows |
| --- | --- |
| **Banking stream signals** | Identifies the application in the top bar. |
| **Flink jobs** | Opens the Flink Web UI in a new tab. Use it to inspect the full job topology, task status, and checkpoints. The link uses port 8081 on the dashboard host. |
| **Service metrics** | Opens the Spring Boot Prometheus scrape endpoint in a new tab. These counters and timers describe the service process across runs. The link uses port 8086 on the dashboard host. |
| **Run guided scenario** | Submits the built-in fixture. It includes a collection and forwarding pattern, shared device usage, a decline and retry, a cycle, a duplicate, and a reversal. It expects 25 published fixture records and 24 canonical revisions. The fixture itself includes a clock transaction. |
| **Stop run** | Appears during an active run. It requests a stop of the publisher or observer. Kafka retains acknowledged transactions and the running pipeline can continue processing them. |
| **Skip to the lab** | Keyboard shortcut from the header to the input and observation controls. It becomes visible when focused. |

The browser disables the run and submit buttons while a request or run is active. The server accepts one active run at a time. Opening another browser tab shows the same latest run. The two service links use the default host ports, so use the configured ports directly if the Compose deployment overrides them.

### Run status and counts

| Display | How to read it |
| --- | --- |
| **Ready** | The dashboard is ready to accept a run. Consult the service status below the Overview panel to see whether Flink and the Oracle-backed API are reachable. |
| **Connecting** | The runner is resolving Kafka topics and partitions and choosing the event-time range. |
| **Publishing** | The producer is sending the input. Kafka acknowledgements increase **Published** and the per-partition counts. The observer can collect downstream records while publication continues. |
| **Collecting evidence** | Publication has finished and the runner is collecting committed Kafka results and Oracle API observations. A windowed signal may appear after its watermark moves. |
| **Run complete** | The guided run met its expected checks and received all closing markers. For a custom run, the runner observed all closing markers and then a quiet period of about 15 seconds without new matching Kafka output. When a graph seed arrives the observer also waits for a graph signal, up to the capture deadline. The graph example uses its own checks described below. |
| **Confirming storage** | All other required evidence for the guided scenario or graph example arrived, including the partition markers. Kafka capture has ended. The dashboard checks the same published signal ID and revision through the Oracle API every 15 seconds for up to an hour. A successful lookup completes the run. Starting another run replaces this check. |
| **Observation ended** | The observation deadline expired. Inspect the partial results already captured. The demo default is 360 seconds from the post-publication observation phase. A service can publish a later result after the dashboard stops collecting. |
| **Run failed** | The runner stopped on an error. Read the text under the status and use the service dashboards or logs to locate the stage. |
| **Stopping** | The server has received a cancellation request. The Stop button stays disabled during cancellation. Pending acknowledgements may still change the counts. |
| **Stopped** | The runner ended after a stop request or interruption. Already acknowledged records remain in Kafka. |
| **Published** | Number of fixture or submitted records acknowledged by Kafka. The runner's extra per-partition closing markers have their own counters. The guided fixture's own clock transaction is included in its 25 inputs. |
| **Canonical** | Number of accepted canonical transaction revisions captured for this run. Multiple increasing revisions of one transaction can count separately. A same-revision retry can make the count lower than Published. |
| **Observations** | Number of observed checklist entries. Guided runs show observed over expected, typically 27 checks with nearest-neighbor search enabled or 26 with it disabled. Custom runs show the count alone. One checklist entry can represent many output records. |
| **Producer rate** | Average acknowledged records per second over the publication period. This measures the demo producer and broker acknowledgements. Flink processing speed, graph projection speed, and end-to-end delay have separate measurements. |

Use the status text together with the counts. **Published** increasing while **Canonical** holds steady can occur while Flink is catching up or waiting for the next checkpoint to commit results. A single input can produce several edges and signals, so an output count can exceed the input count. In the guided scenario the duplicate explains the expected difference of one between Published and Canonical.

## Transaction input

The three source buttons switch the form underneath them. **Generate** creates a reproducible synthetic stream. **Single JSON** sends one transaction. **JSON Lines** validates and replays a file. The message area below the active form reports preparation, acceptance, stop requests, and validation or connectivity errors. **Input accepted** means the demo server staged the request. **Published** confirms the broker acknowledged records.

### Generate

| Control | Meaning |
| --- | --- |
| **Transactions** | Number of records to generate, from 1 through 1,000,000. The form starts at 1,000. |
| **Target tx/s** | Requested producer pacing from 0 through 100,000 records per second. Zero removes pacing so the producer can send as fast as the local stack accepts records. Check **Producer rate** for the measured outcome. |
| **Distribution** | Chooses how recipients or synthetic event timestamps are spread within the workload. It affects the detector input. |
| **Random seed** | Starting value for the deterministic generator. Using the same seed and generation settings repeats the amounts and account relationships under a new run namespace and clock. The initial seed is 42. The presets preserve the current seed. |
| **Accounts** | Size of the account population, from 2 through 100,000. The form starts at 100. A smaller pool makes repeated activity on the same accounts more likely. |
| **Partition routing** | Chooses how the producer assigns raw Kafka partitions. This is independent of the selected account or event-time distribution. |
| **Partition number** | Zero-based Kafka partition ID. It is editable for **Pinned** routing. The selected ID must exist on the broker. |
| **Generate stream** | Submits the selected settings and starts the run. |

The generator creates posted transactions in PLN with amounts from 100 through 25,000 minor units and assigns each consecutive group of four sender indices a synthetic device. A shared-device observation can therefore follow directly from the generator design. It picks distinct sender and receiver accounts for a transfer. Changing either the seed or the population can change which patterns appear. The generator produces the records as needed and the dashboard keeps a bounded input sample.

| Distribution | Effect on the input | How to interpret a comparison |
| --- | --- | --- |
| **Uniform** | Recipients are drawn evenly from the account pool. Event timestamps are spread over a five-minute pane. | Use as a baseline for activity and Kafka routing. A short run still has ordinary variation. |
| **Zipf (long tail)** | A recipient at rank *r* has weight proportional to (1/r^{1.07}). A few accounts receive many payments and the rest form a long tail. | A higher **Fan-in** count can come from the chosen distribution. Inspect the supported subject and sender diversity. |
| **Hotspot** | About 85% of draws choose from the first 1% of recipients, with at least one hot recipient. The remaining draws use the full pool. | Exercises concentrated activity and graph work around busy accounts. Compare it with Uniform using the same routing and volume to see the effect of recipient skew. |
| **Burst** | Uses uniform recipients while clustering about 80% of synthetic event timestamps into an eight-second span near the beginning of the pane. Remaining events are spread later in the pane. | The concentration is in event time. **Target tx/s** still controls the producer's wall-clock pacing, so the two measurements can differ. |

| Routing | Where records go |
| --- | --- |
| **Transaction key** | Hashes each transaction ID over the available raw partitions. On a fixed partition layout the same ID maps consistently. Single JSON and JSON Lines use this routing. |
| **Even spread** | Assigns generated records round-robin across available raw partitions. Compare the similar partition counts in Overview. |
| **Skewed** | Routes approximately 85% of generated records to the first partition and hashes the rest among the others. The observed share varies with the transaction IDs and sample size. |
| **Pinned** | Sends the entire generated run to the selected partition. With one available partition all four strategies place records there. |

Kafka partition routing affects broker intake and source parallelism. Flink can then repartition by a detector key such as a receiver. Even Kafka counts can therefore coexist with a hot detector key. See the [safe partition expansion instructions](../README.md#expand-a-running-demo-from-one-kafka-partition) for an older single-partition setup.

### Generator presets

A preset fills the form. Click **Generate stream** to start publishing.

| Preset | Transactions | Target tx/s | Accounts | Distribution | Routing |
| --- | ---: | ---: | ---: | --- | --- |
| **Baseline** | 1,000 | 1,000 | 100 | Uniform | Transaction key |
| **Hot keys** | 10,000 | 3,000 | 1,000 | Hotspot | Skewed |
| **High load** | 100,000 | 0 | 2,000 | Zipf (long tail) | Even spread |

Use **Hot keys** to see a visibly uneven raw-partition chart as well as receiver concentration. The preset changes multiple variables. Adjust one control at a time if you want to attribute a difference to rate, routing, or recipient skew. Use **High load** to examine backlog and catch-up on your machine. The producer's input limits describe the experiment size and requested pacing. Use the measured rate, Flink backpressure, and downstream counts to assess what the deployment sustained.

### Single JSON

- **Choose a JSON file** loads one UTF-8 transaction object up to 64 KiB. If a file is selected, it takes precedence over pasted text.
- **Or paste one transaction** accepts the same object. Supply integer values for revision, event time, and minor units, and use the exact field names.
- **Load an example** clears the file selection and fills the text field with a posted PLN transaction dated at the current browser time.
- **Isolate replay and shift event time** is checked by default. It scopes imported identifiers to this run and shifts the event timestamps by a common offset. Revisions and intervals between events are preserved. Long identifiers or identifiers containing unsupported URL characters are hashed within the run namespace. Clear the checkbox to keep original IDs and timestamps.
- **Send transaction** validates the input and starts a run. A single posted transaction can demonstrate canonicalization and graph edge projection. Fan-in, cycles, and other multi-event observations need additional qualifying evidence.

The required fields are `transactionId`, `revision`, `eventTime`, `senderId`, `receiverId`, `amountMinor`, `currency`, and `status`. Use a nonnegative revision, a positive Unix timestamp in milliseconds, a nonnegative minor-unit amount, and a three-letter uppercase currency. Valid status values are `AUTHORIZED`, `POSTED`, `DECLINED`, `CANCELLED`, and `REVERSED`. Optional fields are `deviceId`, `cardId`, `ipId`, and `merchantId`. ID values can contain up to 128 characters and must be nonblank and free of control characters. Keep the same transaction ID across lifecycle changes and increase its revision. Follow the [transaction contract](../../signal-contracts/src/main/java/io/bankstream/contracts/TransactionEvent.java) and the [demo example](../README.md#upload-transaction-data).

### JSON Lines

- **JSON Lines file** selects a UTF-8 file containing one complete transaction object per line. The upload accepts up to 250,000 records and 64 MiB total, with a 64 KiB limit per record.
- **Isolate replay and shift event time** has the same behavior as for Single JSON. Clearing it lets you test original identifiers against existing state and original event times against the current watermark. Older accepted revisions can reach the canonical and graph topics while missing online detector windows.
- **Upload and run** validates the entire file before publication. A malformed record, blank record line, or invalid transaction aborts validation. The message identifies the affected line when applicable. A final newline after the last object is supported.

The replay shift preserves input ordering and relative event times. For clean event-time experiments, put earlier events and revisions first. If your file spans a long historical period, split it into smaller chunks so the shifted events and the closing marker fit within the demo broker's one-day future timestamp allowance. Use the dashboard's replay checkbox intentionally when comparing a rerun with the original input.

## Observation tabs

The observation tabs show different views of the same captured run. They remain available during publishing and after the run stops. A signal row opens a dialog even while it is pending, so you can read the definition before evidence arrives.

### Overview

- **Kafka input** opens Pipeline. Its count is the producer acknowledgements for the current run.
- **Coverage** opens the input decisions and coverage issues for this run. Each decision belongs to a physical Kafka input. A single input can lead to several coverage issues.
- **Flink detection** opens Flink. Its count is matched run records observed on `signals.online.v1`.
- **Oracle graph** opens Oracle graph. Its count is matched run records on `signals.graph.v1`.
- **Partition activity** shows zero-based raw topic partitions and the number of input records acknowledged on each. The largest count sets the scale of the bars. Compare the printed counts for absolute volume or ratios between runs. The chart measures publication routing rather than lag or detector occupancy.
- **Observed signals** lists observed Flink and Oracle observation types for this run. Click a type to inspect the representative sample.
- The **Flink** service indicator shows the accessibility of the job overview and the states of the demo jobs returned by Flink. **Signal service and Oracle ready** means the Spring readiness endpoint returned `UP`. **Signal service not ready** means the endpoint returned HTTP 503 or reported `DOWN`. Check the service logs and database connection. **Signal service unreachable** means the dashboard received no HTTP response and cannot determine the database state. A persisted signal lookup or neighborhood row gives record-level evidence.
- The progress bar shows the fraction of checklist observations for the guided run and the fraction of input records acknowledged for custom runs. A custom bar can reach 100% while downstream capture continues.

### Flink

**Online signals** counts run records observed on the online signal topic. **Canonical revisions** counts accepted input lifecycle records. **Watermark markers** shows observed canonical closing marker records over the number the runner expected to send, one per existing raw partition. These markers advance the inputs towards closing the pane. Window completion and publication still depend on the operators and a Kafka checkpoint. The marker count describes boundary progress across partitions for the demo. Use the Flink Web UI for operator watermark and checkpoint details.

Each check row identifies a detector or sketch. **Observed** means the dashboard captured representative active evidence for the row. When a number appears next to Observed, it is the captured count for that wire algorithm. One-hop and two-hop sketches share the wire algorithm `NEIGHBORHOOD_SKETCH`, so their displayed counts can include both scopes. **Pending** indicates the runner can still collect results. An unfinished guided run can mark a required observation **Missing** after the deadline. **No match** means the capture has no matching sample, which is ordinary for a custom input.

When Flink reports job IDs, **Execution jobs** lists them. Open a job to see vertices and counters in a dialog. **Operator** is a Flink job vertex and can represent a chain of operators. **State** describes that vertex's runtime status. **Parallelism** is its subtask count. **Read** and **Written** are cumulative record counters for the job execution, which can include earlier runs. **Backpressure ms** reports the accumulated time spent waiting for downstream capacity as exposed by Flink. An em dash means Flink supplied no usable value for the field. Read and written values can differ because operators filter, join, branch, or aggregate. Reopen the job dialog for an updated snapshot. [Flink detector reference](flink-detectors.md)

### Pipeline

The counters in this tab show **Published**, **Canonical**, **Rejected**, **Edge changes**, and **Feature vectors** during the run. Each has a different unit. Published measures producer-acknowledged input records. Canonical counts accepted lifecycle revisions, Rejected counts emitted rejection records, Edge changes counts individual graph edge revisions, and Feature vectors counts materialized outputs for matching subjects.

| Row | What the dialog contains | How to read it |
| --- | --- | --- |
| **Kafka producer acknowledgements** | Acknowledged record count, size of serialized transaction payloads in bytes, and per-partition counts in Raw evidence. | Use these values to verify the workload reached the broker. The bytes describe payload size before Kafka overhead and compression. |
| **Lifecycle and deduplication** | Published, canonical, and rejected counts. | For the guided fixture, check 25 published and 24 canonical. For a custom stream, observing accepted canonical evidence is enough to mark the row observed. |
| **Rejected or late records** | A bounded sample of Kafka source positions and reasons. Source positions have topic, partition, and offset. | Rejection can mean a raw record was invalid or that its time was behind the online watermark. A late revision can still be counted as canonical and can still update the graph. The guided run can complete with zero rejections. |
| **Transfer and device edge deactivations** or **Graph edge projection** | From, To, Relationship, and State for captured edges. Raw evidence provides the edge ID, transaction ID, revision, and event time. | The guided check looks for reversal deactivations in both transfer and shared-device relationships. Custom runs expose a sample of edge revisions, including active or inactive edges. Higher revisions for one edge ID change its projected state. |
| **Oracle property graph query** | A neighborhood sample read through the Oracle-backed API. | The guided run queries a fixture hub. A custom run starts with the first posted sender. The first active graph seed selects the hub for subsequent queries. The dashboard requests up to 20 edges. A small or empty sample can reflect that subject, the cutoff, and graph limits. |
| **Oracle signal lookup** | The signal ID and revision read back from Oracle and its numeric features. | Compare its ID and revision with published graph evidence. It confirms the service stored and returned a selected graph signal. |
| **Combined online and graph vector** or **Materialized feature vector** | A Kafka feature snapshot for a subject, with its scoped feature count and nested signal records. | The guided run requires a sample combining online and graph evidence. Custom runs can show the first matching vector and prefer a combined sample if one arrives. Each member keeps its own time and scope. Several revisions can belong to the same subject. |

The two extra rows for acknowledgements and rejections appear in Pipeline but are outside the guided pass total. See the [processing and downstream reference](pipeline.md) to trace an edge publication, retraction, or feature snapshot through the topics.

### Coverage

**Published** counts acknowledged inputs. **Decisions** counts distinct raw positions for which the dashboard has received a committed decision. **First posts** counts decisions with `firstPosted=true`, which qualify for first-post detectors. **Coverage issues** counts matching review notices. Counts grow throughout capture. Each dialog retains the first 40 matching records in arrival order. The totals cover the entire capture.

Open **Input decisions** and compare transaction ID, revision, status, amount in minor units, outcome, first-post eligibility and Kafka position. The colored badges count each observed outcome. Expand **Raw evidence** for the original transaction and the processing timestamp.

| Outcome | Effect |
| --- | --- |
| `ACCEPTED` | Advances the canonical revision. A decline, authorization or reversal can be accepted without being a first post. |
| `DUPLICATE` | An identical retry at the current revision leaves the canonical record unchanged. |
| `CONFLICT` | A changed payload at the current revision raises a review notice. The original revision stands. |
| `STALE` | A lower revision cannot replace the current one. |
| `LATE` | The newer revision reaches canonical and graph processing. Online history excludes it and Flink emits a rejection and coverage issue. |
| `INVALID` | Flink could not decode a usable transaction. The dashboard usually catches invalid JSON before Kafka publication. |

**Coverage issues** lists the reason, affected key, UTC time interval and reference. For a lifecycle issue, match its reference to the position in **Input decisions**. Detector and feature limits can instead identify a transaction or signal. The guided run expects 24 accepted revisions, one duplicate and a `CORRECTION` for the reversed payment. The initial posting and its reversal are 15 seconds apart. A notice identifies work to investigate. The dashboard does not perform historical replay or close issues.

**Run revision example** starts a separate isolated five-record run. Follow the payment from `ACCEPTED` to `DUPLICATE`, `CONFLICT`, `ACCEPTED` and `STALE`. The two accepted revisions create then deactivate the transfer. Reopening the older revision leaves the edge inactive.

**Independent Oracle audit** covers all runs. **Last scan** is the service scan timestamp in local browser time. The dashboard flags scans older than three minutes. **Unverified offsets** measures the distance remaining in the audit of committed raw and signal partitions. **Open issues** comes from Oracle's open repair view and can include earlier runs. Zero offsets can coexist with open issues. Missing readings display a dash. These values do not determine guided completion.

### Oracle graph

**Run graph example** publishes 14 transfers through the live pipeline. Each of two hubs receives payments from three senders, forwards money to three recipients, and reaches a further account through one recipient. Compare the two **Fan in** and **Rapid relays** counters with the graph outputs. One active signal of either kind can seed many observations. The example waits for all closing markers, a stored seed, a returned neighborhood, a stored graph signal, all eight graph signal types and the optional nearest-neighbor measurement when enabled.

| Display | What to check |
| --- | --- |
| Ready | Start the graph example or the full guided scenario. |
| Waiting for Flink | Check decisions and canonical revisions. Kafka outputs become visible after successful checkpoints. |
| Awaiting seed | Look for active fan-in or rapid relay evidence. A single payment with retries cannot produce either pattern. |
| Awaiting storage | The service has yet to confirm the seed. Compare edge and online write counts with retries. Review the projection log for JDBC codes. |
| Awaiting result | Inspect projected edges, barrier waits and graph retries. Confirm whether results are reaching Kafka. |
| Graph signals received | Open a graph observation for its features. Check **Pipeline → Oracle signal lookup** to confirm the database read. |

**Edges written**, **Online written**, **Edge retries** and **Online retries** reflect service projection totals across all runs. **Edge lag** and **Online lag** show the largest reported partition lag across the workers for that topic. These readings can lag behind a poll or include earlier runs. A dash means no valid sample is available. **Graph retries** counts failures inside the worker. Compare successive readings. A past retry can remain visible after a service recovers.

**Graph signals** counts matched graph-topic records. **Sampled edges** counts the API neighborhood rows the dashboard captured. These values refer to different operations. One seed can produce a summary and multiple target observations. The API sample is a verification query for a subject. Each graph detector can work from its own bounded neighborhood at the seed's event time.

Open a graph row to inspect the seed or target subject, scope, coverage, evidence IDs, and metrics. Compare taint scores and PageRank ranks within the same seed and sample. Read landmark distance in hops, temporal label outputs in their local graph context, and nearest-neighbor distance as vector similarity. The structural embedding computes the graph vector. The nearest-neighbor row is based on a distance field in the embedding signal. A lower distance indicates more similar vectors for the selected comparison. Treat every output as detector evidence for downstream evaluation. [Oracle detector reference](oracle-detectors.md)

**Pending in Oracle** shows outstanding fan-in and rapid relay revisions for the whole deployment. Each queue is sampled every 15 seconds in the demo, including leased requests and requests in the settle delay. A busy rapid relay queue can coexist with a short fan-in queue because the worker allocates slots to each algorithm. The optional scan is disabled outside Compose unless `GRAPH_BACKLOG_CRON` is set.

**Graph result storage** shows how many graph results the service wrote back into Oracle, how many times the projection retried, and its Kafka lag. The graph tab can show published results before the stored lookup succeeds.

**Graph worker** shows service totals since startup. **Barrier waits** counts polls blocked while Oracle catches up with the required graph edges. **Seeds staged** counts seed analyses committed to Oracle. **Results published** counts outbox records acknowledged by Kafka and marked published. One seed can produce multiple results. If waits keep growing while staging stalls, inspect the edge projection and quarantine. These totals update even after the current run finishes.

## Evidence dialogs and input sample

A detector dialog shows the stage, observation name, a short interpretation, and the sample's subject and scope. **Bounded evidence** appears when the signal sets `truncated`. Under that label, retained state or capped evidence can limit how much of the neighborhood, path, or activity is represented. Numeric tiles show available features with up to four decimal places. Expand **Raw evidence** for the full keys and captured values. For edge, rejection, and execution-job evidence, the dialog also forms a compact table.

| Raw signal field | Meaning |
| --- | --- |
| `signalId` and `revision` | Identity and version of this finding. Consumers can use the pair to deduplicate delivery and apply changes. |
| `algorithm` | Stable detector identifier on the wire. The dashboard can give multiple views of one identifier when scopes or fields differ. |
| `subjectId` | Entity the observation describes, typically a typed account or identifier. |
| `transactionId` | Associated transaction for observations tied to one source revision. Windowed or aggregate observations may leave it empty. |
| `eventTime` | Detector's business-time timestamp in Unix milliseconds. Its meaning depends on the detector, such as a window end, a closing transfer, or a seed cutoff. |
| `scope` | Optional discriminator for dimensions such as role and currency, hop profile, bucket, or shard. The feature view can keep distinct scopes of the same algorithm separately. |
| `features` | Numeric values defined by the detector. Check units, bounds, and direction in the detector chapter before comparing records. |
| `evidence` | Supporting identifiers such as input transaction IDs. Some graph observations include other kinds of identifiers, including a nearest neighbor. The evidence list is bounded. |
| `active` and `truncated` | An active record represents present evidence at its given revision. An inactive revision can retract earlier evidence. Truncation flags limited coverage or evidence according to the detector. |

Close a dialog with **×** or **Escape**. Focus returns to the row or job that opened it when that control is still present. Opening another observation shows its own sample. Captured samples explain the run while counters can continue to grow.

**Input transaction sample** expands the sent or planned fixture data retained by the dashboard. Custom runs retain up to 40 input records as they are prepared for publication. The displayed fraction gives the sample size relative to the planned input when the sample is smaller. Use **Published** for acknowledgements. The table shows Transaction ID, revision, sender, receiver, amount in display currency, status, and ISO UTC event time. It shortens run-prefixed identifiers for display. In Raw evidence, the full IDs include types and any run prefix. The footer shows the run ID and latest captured input event time in UTC.

## Display behavior and sample limits

The header icon, decorative tracks, arrows and accent colors help locate controls. They do not measure throughput or risk. The status text and numeric values carry the meaning. The tabs change only the displayed panel. The active input form and selected observation panel can be changed independently.

| Element or symptom | What the implementation actually does |
| --- | --- |
| Status message and feedback beneath the input | Run status comes from the shared server snapshot. Form feedback describes the last local request. A conflict response means another run holds the server. Reconnecting can leave previously rendered numbers on screen. |
| Four stage cards, colored bars and **Observed signals** buttons | Stage cards switch panels. A bar is scaled against the largest acknowledged partition count in this run. The list includes observed Flink and Oracle signals only. Empty partition metadata can indicate a failed broker lookup. |
| **How to read this tab** and explanation under a check | These are static help texts. The actual values come from the captured payload. Selecting a pending check can show help before evidence exists. |
| Number tiles, status text and **Raw evidence** | The browser displays the first ten metric fields and formats numbers to at most four fractional digits. Expand JSON to see more precision and fields. A displayed zero can be a rounded value. Empty checks have no raw payload. |
| **From**, **To**, **Relationship**, **State** | Endpoints and relationship type describe an observed edge. Inactive deactivates the given edge ID at that revision. The same two endpoints can still have other active edges. |
| **Kafka source position**, **Reason** | Use topic, partition and offset to retrieve a retained source message. The rejection row follows raw rejections only. Projection quarantine is a separate topic. Up to 40 raw rejections and 40 distinct custom edge revisions are sampled. |
| **Transaction**, **Rev**, **From**, **To** | The original transaction token and its lifecycle revision, followed by sender and receiver account tokens. The browser shortens the run prefix. These fields do not establish legal ownership. |
| **Amount**, **Status**, **Event time** | The browser formats minor units using the currency's display precision. Status is the submitted lifecycle state. Time is ISO UTC, possibly shifted for replay. Card, IP, device and merchant tokens are not columns in this table. |
| Footer and progress | The footer timestamp is the largest input event time captured so far, including the guided clock where present. It is neither the last checkpoint nor a database freshness guarantee. |

### Refresh and capture clocks

The browser requests the current run again about one second after each response and polls system status about every five seconds. The server independently refreshes its service snapshot with an eight-second delay between attempts. During observation the runner tries outstanding Oracle probes roughly every two seconds. A job dialog issues one operator request when opened. Reopen it for a fresh reading. Only the current run's in-memory snapshot is presented.

| Browser request | Action |
| --- | --- |
| `GET /revisions.jsonl` | Load the five example records for isolated replay through the JSON Lines endpoint. |
| `GET /api/demo/run` | Read the latest run. A pending browser submission temporarily suppresses status refresh. |
| `POST /api/demo/graph` | Start the two-hub example for Oracle graph analysis. |
| `POST /api/demo/run`, `DELETE /api/demo/run` | Start the guided fixture or request cancellation. |
| `POST /api/demo/generate` | Submit generator count, account population, seed, distribution, pacing and partition strategy. |
| `POST /api/demo/transaction?replay=true`, `POST /api/demo/jsonl?replay=true` | Send a JSON object or a newline-delimited body. Clearing replay sends `false`. |
| `GET /api/demo/system`, `GET /api/demo/flink?job=…` | Read cached readiness, service metrics and partition metadata or fetch an individual job snapshot. |

See the [browser renderer](../src/main/resources/web/demo.js), [capture logic](../src/main/java/io/bankstream/demo/DemoEvidence.java) and [service probes](../src/main/java/io/bankstream/demo/DemoSystem.java).

## Guided reading sequence

1. Run the fixture and watch **Published** and **Canonical**. The expected 25-to-24 difference demonstrates deduplication. Open **Coverage** to locate the duplicate and reversal notice.
2. Open **Overview** and review the partition counts. Guided input is deliberately sent through one raw partition. The Flink tab shows the additional closing markers used across the broker's partitions.
3. Open **Flink → Three-transfer cycle**. Read the evidence IDs in order and compare them with the relevant entries in the input sample. Revisit **Fan-in** to see an example of a windowed account-level result.
4. Open **Pipeline → Transfer and device edge deactivations**. Match the inactive edge records to the reversed transaction. Open **Oracle property graph query** to view the returned neighborhood.
5. Open **Oracle graph** and compare a seed summary with a target observation. Then open **Pipeline → Combined online and graph vector** to see how scoped features for one subject reach downstream consumers.
6. Generate a Baseline stream and another run using only one changed setting. Compare partition counts, observed signal volumes, and the observation timeline. For an original-timestamp replay, read **Rejected or late records** alongside the canonical count.

For operational and implementation detail, continue with the [pipeline reference](pipeline.md), [Flink detector reference](flink-detectors.md), or [Oracle detector reference](oracle-detectors.md).
