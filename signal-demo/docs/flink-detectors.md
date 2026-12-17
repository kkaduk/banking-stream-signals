# Flink detector reference

The Flink tab shows observations from `signals.online.v1`. Each observation identifies a subject, an algorithm, the relevant event time, numeric features, and sampled transaction evidence. Use the [dashboard guide](dashboard.md) to find and open the observations, and the [processing guide](pipeline.md) to trace a record from Kafka through the feature view and Oracle.

## What goes into a detector

The transaction job loads five providers through Java's `ServiceLoader`. They attach to the same canonical stream and run as parallel branches. The runner can select provider names with `--detectors` or `FLINK_DETECTORS`. The demo starts all five. Ten algorithm IDs result from the five providers. The neighborhood algorithm has both one-hop and two-hop scopes. [Provider registry](../../signal-flink/src/main/resources/META-INF/services/io.bankstream.flink.SignalDetector) · [Job wiring](../../signal-flink/src/main/java/io/bankstream/flink/SignalPipeline.java)

| Provider | Flink tab observation | Value of `algorithm` | Subject |
|---|---|---|---|
| `star-counters` | Transaction velocity | `VELOCITY` | Account or typed identifier |
| `star-counters` | Fan-in | `FAN_IN` | Receiving account |
| `star-counters` | Fan-out | `FAN_OUT` | Sending account |
| `star-counters` | Shared identifier | `SHARED_IDENTIFIER` | Device, card, IP, or merchant |
| `star-counters` | One-hop neighborhood sketch | `NEIGHBORHOOD_SKETCH` | Account or typed identifier |
| `transfer-motifs` | Two-hop neighborhood sketch | `NEIGHBORHOOD_SKETCH` | Starting account |
| `adjacency` | Bounded adjacency | `BOUNDED_ADJACENCY` | Sending account |
| `temporal-cep` | Decline followed by a posted transfer | `TEMPORAL_CEP` | Sending account |
| `transfer-motifs` | Rapid relay | `RAPID_RELAY` | Intermediate account |
| `transfer-motifs` | Three-transfer cycle | `CIRCULAR_TRANSFER_3` | Starting account of the ordered cycle |
| `bucketed-union-find` | Time-bucketed Union-Find | `TIME_BUCKETED_UNION_FIND` | Representative account of the fragment |

Flink keys lifecycle state by transaction ID. An equal or lower revision than the retained revision is ignored. Every newly accepted revision can appear in the canonical topic and can update the graph. The detector branches receive revisions strictly ahead of the current event-time watermark. The first watermark-eligible `POSTED` revision for a transaction ID supplies the transfer observation for most detectors. The sequence detector also accepts eligible `DECLINED` revisions. The default retention for lifecycle state is 48 hours of processing time, so first observation and revision comparison are relative to the retained history.

A revision at or before the watermark can still be present in the canonical and graph topics. Look for `PAST_ONLINE_WATERMARK` on the rejection stream to understand why it did not contribute to online detection. The Flink source uses valid transaction event timestamps, two seconds of out-of-order allowance by default, and 15 seconds of idle-source timeout by default. Windowed results appear once the watermark reaches the required timer. Other results can be emitted as matching records arrive. Both are published through the job's checkpointed Kafka sink.

A reversal can deactivate the corresponding edges in Oracle. Previously published Flink observations still describe the eligible transfer history seen by those detectors. The online providers emit positive observations with `active=true` and signal revision `1`. To establish current graph state after a reversal, follow the edge revisions or query Oracle. [Lifecycle handling](../../signal-flink/src/main/java/io/bankstream/flink/CanonicalLifecycle.java) · [Job options](../../signal-flink/src/main/java/io/bankstream/flink/FlinkOptions.java) · [Signal construction](../../signal-flink/src/main/java/io/bankstream/flink/SignalOutput.java)

## Velocity, fan-in, fan-out, and shared identifiers

The star-counter provider expands each eligible posted transfer into several observations. One records the sender under `OUTGOING` and one records the receiver under `INCOMING`. Optional device, card, IP, and merchant fields each add an `ASSOCIATED_ACCOUNT` observation. An association uses the typed identifier as the subject and the sending account as its counterparty. The key is the combination of subject, role, and three-letter currency code.

The provider keeps aligned five-minute event-time panes for each key. The start of a pane is inclusive and its end is exclusive. At pane close, the state is removed, and emitted signals use the pane end as `eventTime`. The `scope` field is `<role>:<currency>` and the top-level `transactionId` is null for these aggregated signals. Examine `evidence` to see sampled transaction IDs. Compare figures within the same subject, role, currency, and time window. A single transfer can contribute to several keys, so adding counts across rows can count that transfer more than once.

The configurable `--fan-threshold` or `FLINK_FAN_THRESHOLD` defaults to **3**. The first threshold below uses the number of transfers. The other thresholds use the number of distinct counterparties for the key.

| Algorithm | Trigger | Features and interpretation |
|---|---|---|
| `VELOCITY` | At least the threshold number of observations in the pane. Repeat transfers with the same counterparty count. | `transaction_count_5m` counts observations. `amount_minor_5m_<CCY>` sums their amounts in that currency's minor unit. For PLN, `38100` is PLN 381.00. Frequent small payments can produce a high count with a modest total. |
| `FAN_IN` | A receiving account reaches the distinct-sender threshold. | `distinct_counterparties_5m` counts sending accounts in the `INCOMING` scope. It describes concentration into the receiving account. This is a default Oracle graph seed. |
| `FAN_OUT` | A sending account reaches the distinct-receiver threshold. | `distinct_counterparties_5m` counts receiving accounts in the `OUTGOING` scope. It describes dispersion from the sending account. |
| `SHARED_IDENTIFIER` | The same typed identifier reaches the distinct-sending-account threshold. | `distinct_counterparties_5m` counts linked sending accounts in the `ASSOCIATED_ACCOUNT` scope. Inspect the subject prefix to distinguish a shared device from a shared card, IP, or merchant. Common infrastructure can produce legitimate matches. |

For example, the guided run sends three PLN transfers to `hub-a` from three payers that share a device. The incoming velocity shows three transfers totaling PLN 381.00. The same events support a fan-in count of three for the hub and a shared-identifier count of three for the device. Three later transfers from the hub to different recipients create a separate outgoing row, with its own scope and evidence.

The provider keeps exact distinct IDs up to the greater of the fan threshold and `--adjacency-limit` or `FLINK_ADJACENCY_LIMIT`, which defaults to 128. It updates a sketch alongside the exact list. After an overflow, the distinct count uses the larger of the exact limit and the rounded sketch estimate. The pane retains at most eight evidence IDs, choosing lexicographically smallest IDs. `truncated=true` means the exact distinct list overflowed, the evidence was sampled because the pane had more than eight observations, or both. The velocity count and sum still accumulate every eligible observation in the pane. `distinct_panes_approximated` increments when a pane first overflows. [Star counter implementation](../../signal-flink/src/main/java/io/bankstream/flink/detector/StarCounterDetector.java) · [Guided fixture](../src/main/java/io/bankstream/demo/Scenario.java)

## Neighborhood sketches

Both neighborhoods use a 128-register HyperLogLog-style sketch. They hash counterparty IDs, retain the maximum rank in each register, and apply a small-cardinality correction when enough registers are empty. The output is a rounded distinct estimate. The reported `relative_standard_error` is `1.04 / sqrt(128)`, about **9.19%**. It describes sketch precision. Missing edges or paths, time-window eligibility, and capacity limits can affect coverage independently.

| Scope | Implementation | Features and evidence |
|---|---|---|
| `INCOMING:<currency>`, `OUTGOING:<currency>`, or `ASSOCIATED_ACCOUNT:<currency>` | The one-hop sketch is emitted by the star-counter branch when its same-role pane reaches the distinct-counterparty threshold. It uses the same subject, scope, pane end, and evidence sampling as the corresponding fan or shared-identifier signal. | `estimated_unique_neighbors_5m` counts distinct immediate neighbors in that pane and direction or association role. Use the fan signal's exact count when it is available and the pane did not overflow. |
| `TWO_HOP_RELAY:<currency>` | The transfer-motif branch groups qualifying paths by starting account and currency. It places each path in the five-minute pane containing the second leg's event time and adds that leg's destination to the sketch. The rounded estimate must reach the configured fan threshold. | `estimated_unique_relay_neighbors_5m` estimates distinct destinations among qualifying two-leg paths. Evidence is the two transfer IDs of the first observed path for that pane. `truncated` reflects any retained path already marked as truncated. |

The two-hop sketch uses the shared motif rules described below, including the one-hour maximum between legs and amount similarity of at least 0.65. The first leg can come from an earlier pane. Multiple paths to the same target contribute one distinct destination. In the guided run, a payer can reach several recipients through the hub. An online payload carries the common `NEIGHBORHOOD_SKETCH` algorithm ID in both cases. Read its `scope` and feature keys to tell the two observations apart. [Sketch implementation](../../signal-flink/src/main/java/io/bankstream/flink/detector/DistinctSketch.java) · [Two-hop calculation](../../signal-flink/src/main/java/io/bankstream/flink/detector/MotifDetector.java)

## Bounded adjacency

For each sending account, the adjacency provider retains outgoing neighbors and their most recent event timestamps. It advances the account's reference time to the highest eligible event time seen for that sender. It prunes neighbors that are at least 24 hours old at that reference time and uses event-time timers for cleanup. If the neighbor count exceeds the configured adjacency limit, it evicts the oldest entry, using the neighbor key to break timestamp ties.

An observation is emitted when a receiver is new to the retained 24-hour view or its previous entry has expired, provided the receiver still fits after pruning. The subject is the sender. The event that introduced the neighbor supplies the top-level `transactionId` and the evidence ID. The signal timestamp is the sender's reference time, which can be newer than that individual transaction.

| Feature | Interpretation |
|---|---|
| `outgoing_degree_24h` | Number of distinct outgoing neighbors currently retained for the sender. A value at the cap is bounded evidence of activity. |
| `observed_new_counterparty` | Always `1` on emission. The receiver is newly observed in this retained view. Expired or evicted relationships can be observed again. |

The cap defaults to **128**. `truncated=true` indicates that a size-based eviction can still affect the sender's 24-hour view. Compare `degree_evictions` across load profiles to see when heavy fan-out begins to constrain coverage. Incoming edges are analyzed by fan-in and Oracle's eligible graph queries. Adjacency observations focus on the sender's outgoing history. [Adjacency implementation](../../signal-flink/src/main/java/io/bankstream/flink/detector/AdjacencyDetector.java)

## Decline followed by a posted transfer

`TEMPORAL_CEP` is a keyed state machine. It groups eligible declines and first posted revisions by sender and buffers them until their event-time timers fire. It stores the most recent eligible decline. A subsequent eligible posting consumes that decline when its timestamp is strictly later and the gap is at most five minutes. Events sharing a timestamp are ordered by transaction ID within their batch. A decline at the same timestamp as a posting cannot serve as its earlier leg. If more than one eligible posting shares the matching timestamp, only the first matching one consumes the decline.

The subject is the sending account. The payload's transaction ID is the posted transaction, and the evidence lists the decline followed by the posting. `decline_to_post_ms` is the elapsed time in milliseconds. In the guided fixture the example occurs at pane start plus 10 seconds and 15 seconds, producing a gap of **5,000 ms**. The condition groups by sender. The two events can have different transaction IDs, recipients, amounts, or currencies, so use the evidence to assess whether they relate to the same payment attempt.

The pending timestamp buffer defaults to **64** events per sender through the common motif limit. An event dropped because the buffer is full increments `pending_limit_drops`. Subsequent matches can carry `truncated=true` until the dropped event's five-minute relevance period has passed. [Sequence detector implementation](../../signal-flink/src/main/java/io/bankstream/flink/detector/TemporalCepDetector.java)

## Rapid relay and three-transfer cycle

These features share an incremental temporal join. Each non-self first posted transfer is routed as an incoming leg at its receiver and an outgoing leg at its sender. The join groups on the middle account `B` and looks for `A → B → C`. The legs must have strictly increasing event times within one hour, the same currency, and distinct endpoints `A` and `C`. The amount similarity is the smaller amount divided by the larger amount. A zero amount gives a similarity of zero. The first two amounts must have similarity of at least **0.65**. Arrivals can match in either order if both legs are still eligible and retained.

### Rapid relay

`RAPID_RELAY` filters that qualifying two-leg path to a gap of at most **10 minutes**. The subject is the intermediary `B`. The top-level transaction ID and event time come from the second leg. Evidence contains both IDs in event-time order.

| Feature | Interpretation |
|---|---|
| `duration_ms` | Elapsed time from the first transfer to the second. |
| `amount_similarity` | Amount ratio between zero and one. A value near one supports a similar-sized incoming and outgoing payment. Transaction timing and amounts provide pattern evidence. |

For example, the fixture transfer from `payer-a1` to `hub-a` at pane start plus 20 seconds is PLN 126.00. The first transfer from the hub to `recipient-a1` occurs 28 seconds later for PLN 119.00. This pair qualifies with `duration_ms=28000` and similarity about 0.944. The Oracle worker can use a rapid-relay observation to explore the intermediary from the second transfer's event-time cutoff.

### Three-transfer cycle

`CIRCULAR_TRANSFER_3` joins qualifying two-leg paths with a third leg in the reverse endpoint direction. The join key includes the ordered endpoint pair and currency, so the third transfer must be `C → A` in the same currency. Its event time must be strictly later than the second leg and at most **one hour** after the first. Its amount must have similarity of at least **0.65** to the first transfer. The earlier two-leg match has already checked the first and second amounts.

The subject is `A`. The third transfer supplies the transaction ID and event time. The three IDs in `evidence` give the transfer order. `duration_ms` spans the first and third events and `closing_amount_similarity` compares the first and third amounts. The guided ring example uses PLN 100.00, PLN 98.00, and PLN 97.00 over six seconds, yielding `duration_ms=6000` and closing similarity `0.97`.

### Buffer limits and interpretation

The path join holds incoming and outgoing legs separately per middle account. The cycle stage holds candidate paths and closing legs separately per ordered endpoint pair and currency. The common `--motif-limit` or `FLINK_MOTIF_LIMIT` defaults to **64** entries per buffer. It expires entries outside the one-hour horizon using event-time cleanup and drops the oldest candidate under pressure, breaking timestamp ties by ID. The signal can carry `truncated=true` when a relevant buffer had an eviction. `paths_emitted` counts intermediate candidates. `incoming_legs_evictions`, `outgoing_legs_evictions`, `paths_evictions`, and `closing_legs_evictions` indicate where coverage was limited. Multiple qualifying paths can share a transfer and produce multiple signals. Inspect the ordered evidence IDs before counting distinct incidents downstream.

Both motif types describe continuity of observed transfer patterns. Until reconciled with an account ledger or transaction lineage, the amounts are matching evidence and may involve unrelated funds or legitimate routing. [Motif implementation](../../signal-flink/src/main/java/io/bankstream/flink/detector/MotifDetector.java) · [Out-of-arrival-order cycle test](../../signal-flink/src/test/java/io/bankstream/flink/MotifDataStreamIT.java)

## Time-bucketed Union-Find

The provider treats each eligible non-self transfer as an undirected connection for connectivity purposes. It adds it to both an aligned one-hour epoch and an aligned one-day epoch. Each forest has its own Flink state keyed by epoch duration, epoch end, and shard. The shard is the receiving account's Java hash modulo the configured shard count. These shards are internal to the detector and independent of the topic's Kafka partitions. The standalone job defaults to **16** detector shards and Docker's guided job uses **1**.

The union-find structure follows parent pointers with path shortening and joins the smaller fragment to the larger fragment. The lexicographically smaller representative wins equal-size ties. It emits when a new union first brings a fragment to at least **3** accounts or the merged size crosses a new power-of-two boundary compared with the larger pre-merge fragment. For gradual growth this yields sizes such as 3, 4, 8, and 16. The threshold is based on growth and a merge can land above a boundary. The signal's subject is the chosen representative account at that moment. The triggering transfer supplies its evidence.

| Feature | Interpretation |
|---|---|
| `fragment_size` | Number of accounts joined in this detector shard and epoch as of this merge. |
| `epoch_end_ms` | Exclusive epoch end in epoch milliseconds. |
| `epoch_duration_ms` | 3,600,000 for the one-hour forest or 86,400,000 for the one-day forest. |
| `shard_count` | Configured number of detector shards. The individual shard also appears in `scope` as `TRANSFER:<duration ms>:SHARD:<shard>`. |

`--dsu-vertex-limit` or `FLINK_DSU_VERTEX_LIMIT` defaults to **4,096** distinct vertices per forest key. A transfer that would add vertices beyond that cap is skipped and increments `vertex_limit_drops`. `truncated` is set when an epoch reached its cap or when multiple shards are used. Compare one-hour and one-day rows within their own scopes. A typical transfer can affect both forests, and accounts may recur across shard-local fragments. A connected fragment can contain many directed payment paths, and its membership expresses observed connectivity. [Union-find implementation](../../signal-flink/src/main/java/io/bankstream/flink/detector/BucketedUnionFindDetector.java) · [Demo submit settings](../docker/submit-flink.sh)

## What downstream consumes

1. **Signal topic and database projection.** Online providers emit each observation on `signals.online.v1` with a deterministic signal ID used as its Kafka key. The ID derives from the algorithm, subject, and the observation's evidence identity or time scope. The service persists each ID and revision. Query by subject to see the latest active signal per algorithm and scope, and use the exact signal ID to retrieve its current record. [Signal construction](../../signal-flink/src/main/java/io/bankstream/flink/SignalOutput.java) · [Oracle signal projection](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java)
2. **Oracle graph analysis.** `FAN_IN` and `RAPID_RELAY` are the default seed algorithms. The worker processes an eligible persisted seed after its settling delay and queries the independently projected graph at the seed's event-time cutoff. Fan-in supplies a receiving account with a pane-end cutoff. Rapid relay supplies an intermediary with a second-leg cutoff. The other online observations are available as evidence and features and do not initiate warm analysis with the default seed list. A seed can produce several downstream graph observations, depending on its reachable sample. See the [Oracle detector reference](oracle-detectors.md). [Graph worker defaults](../../signal-service/src/main/resources/application.properties)
3. **Assembled features.** The feature-view job consumes both online and Oracle signals. It keeps a recent winner per subject and algorithm-plus-scope family and emits `signals.features.v1`. A five-minute `INCOMING:PLN` sketch and a `TWO_HOP_RELAY:PLN` sketch can coexist in one vector. Multiple rapid-relay observations with the same subject and null scope compete for the same family. A higher revision of the same signal replaces that signal. For different active IDs in a family, the view uses event time and then the lexicographically greater signal ID on a tie. A vector is a compact feature view and the signal topic or Oracle records provide the individual observations. See the [processing guide](pipeline.md) for retention, limits, and the details of graph revisions. [Feature view implementation](../../signal-flink/src/main/java/io/bankstream/flink/view/FeatureView.java)

When joining observations for an investigation, use the subject, scope, timestamp, and underlying evidence IDs. The following comparisons stay within the meaning of each output.

| Online observation | Evidence a downstream evaluator can combine |
| --- | --- |
| `VELOCITY` | Compare counts and amounts in the same currency and direction. Use the corresponding fan signal to see whether high volume also involved diverse counterparties. |
| `FAN_IN` | Join the receiving account's pane with its Oracle seed summary and then inspect target findings for reachable entities. Keep the seed cutoff when comparing the graph result to the original collection pane. |
| `FAN_OUT` | Compare outbound recipient diversity with inbound sender diversity and the hub's actual relay evidence. Similar aggregate counts by themselves supply only pane-level timing. |
| `SHARED_IDENTIFIER` | Compare the association's typed subject with projected `SHARED_*` edges or related accounts. The Oracle graph edges come from posted transaction fields, so a valid association edge can exist before a shared-identifier threshold is met. |
| `NEIGHBORHOOD_SKETCH` | Keep each direction and hop scope separate. Combine an estimated two-hop destination count with qualifying path samples when following a hub across recipients. |
| `BOUNDED_ADJACENCY` | Use the sampled transaction ID to inspect a newly retained neighbor, then compare the latest edge revision if a correction or reversal is relevant. |
| `TEMPORAL_CEP` | Follow the ordered decline and posting IDs. Use qualification details from both transaction records to assess the sequence at the sender level. |
| `RAPID_RELAY` | Use the focal intermediary and ordered legs alongside the Oracle seed cutoff. Keep shared transaction IDs when comparing multiple relay matches. |
| `CIRCULAR_TRANSFER_3` | Follow all three evidence IDs in order to locate the closing payment. Use the full path evidence to distinguish multiple candidate cycles involving the same accounts. |
| `TIME_BUCKETED_UNION_FIND` | Use the reported shard, epoch duration, and end when comparing fragment changes. A downstream view keyed by the representative can change its subject when fragments merge. |

The guided fixture exercises all ten online algorithm IDs and the scoped two-hop sketch. For an uploaded or generated stream, a missed threshold, a late transfer, a different currency or role, an unclosed pane, and bounded state can all explain a missing result. Inspect the source records, watermark markers, and recorded evictions before interpreting the detector counts. [Guided fixture integration test](../src/test/java/io/bankstream/flink/DemoFixtureIT.java)
