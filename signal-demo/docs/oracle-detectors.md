# Oracle graph detectors

The Oracle graph lane enriches an online observation with evidence from nearby projected transactions. Open **Oracle graph** to inspect the resulting scores, path evidence, community size, and structural similarity. Use **Pipeline** to check whether the Oracle API could retrieve a neighborhood and a Kafka graph signal. A graph output represents one subject in one recent, bounded sample around a seed. Its score measures a property of that sample. The demo publishes evidence for downstream evaluation.

- [Dashboard controls and observation windows](dashboard.md)
- [Processing stages, signal envelope, and downstream feature view](pipeline.md)
- [Flink detector reference](flink-detectors.md)

## What starts graph analysis

The demo enables the Spring Boot graph worker and uses `FAN_IN` and `RAPID_RELAY` as its default seeds. A **seed** is a persisted signal revision whose `subjectId` becomes the starting vertex. For fan-in this is the collecting account. For rapid relay this is the middle account. The worker starts its weighted computations from the seed vertex and uses the seed’s evidence for provenance. A larger `distinct_counterparties_5m` or a shorter relay supplies useful context for an evaluator. Neither metric scales the initial taint or PageRank mass. Each built-in uses the same bounded sample for a seed revision. [Graph worker](../../signal-service/src/main/java/io/bankstream/service/GraphWorker.java) · [Graph analysis implementation](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java)

The seed, edge, and graph-output projections run independently. A seed is eligible once its latest revision has been in Oracle for the settle delay and that revision is newer than its last completed work revision. Seeds are ordered by pending update time and then signal ID within each configured algorithm. The delay gives the edge projection time to catch up. The read-only sampling transaction uses a consistent database view of the edges available when analysis runs. Its inclusive business-time bounds are `max(0, seed.eventTime − lookback)` through `seed.eventTime`. Oracle stores the latest edge revision by edge ID, so a historical cutoff queries the latest corrected graph within that time slice. An edge correction can affect a future sample. Automatic rescheduling by changed edge is outside the current worker. [Oracle seed selection and sampling](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java)

| Demo setting | Default | Effect |
| --- | --- | --- |
| `GRAPH_SEED_ALGORITHMS` | `FAN_IN,RAPID_RELAY` | Selects which persisted signal algorithms become seeds. Under these defaults, the graph outputs do not become new seeds. |
| Settle delay and polling | 5 seconds and 1 second in Compose | The delay gates each seed revision by its Oracle update time. The poll delay is measured after the preceding worker cycle finishes. The base service defaults outside Compose are 10 seconds and 2 seconds. |
| `GRAPH_LOOKBACK` | 24 hours | Sets the edge time window and the decay half-life used by weighted computations. |
| `GRAPH_MAX_HOPS` | 2 | Caps graph expansion from the seed and bounds taint propagation. |
| `GRAPH_MAX_VERTICES` | 128 | Caps unique visited subjects, including the seed. |
| `GRAPH_MAX_NEIGHBORS` | 32 | Caps retained edge observations per expanded subject. Repeated observations of one neighbor can compete for this budget. |
| `GRAPH_ROUNDS` | 10 | Caps personalized PageRank and temporal label rounds. The embedding uses its own fixed two mixing rounds. |
| `GRAPH_BATCH_SIZE` | 8 | Budget for seed selection per worker cycle. Integer division across two configured algorithms gives up to four seeds for each. |
| `GRAPH_OUTPUT_BATCH_SIZE` | 512 | Maximum outbox rows taken per publication batch. The worker drains a full pending batch before considering new seeds on that cycle. |
| `DEMO_ENABLE_ANN` | `true` | Enables storing and querying Oracle vectors in the worker and exposes the nearest-neighbor check in the demo. |
| `DEMO_ENABLE_HNSW_INDEX` | `false` | Controls installation of the optional HNSW index, independently of whether the worker runs the vector query. |

[Spring configuration](../../signal-service/src/main/resources/application.properties) · [Demo Compose settings](../compose.yaml) · [HNSW setup](../README.md#enable-an-hnsw-index)

## How to read the sample

Oracle’s `GRAPH_TABLE` query starts at the current frontier. It follows active transfers in their outgoing direction and can traverse active shared identifiers in either direction. A payer who sent money **into** a seed account will appear in the seed signal’s incoming transaction evidence. To appear in the outward graph sample, that payer needs a traversable outward route from the seed. For example, a device can connect accounts at two hops through `account → device → account`. A forward transfer from a recipient can also give the seed a two-hop account path. [Neighborhood SQL](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java)

The sample uses breadth-first search. Each expanded origin contributes observations ordered by newest event time and then edge ID. Oracle fetches one extra observation per origin so the traversal can detect that the neighbor cap was exceeded. Each newly admitted vertex gets a distance and a predecessor edge on its first visit. Later observations can contribute additional weighted arcs for ranking and propagation. Vertices reached at the last allowed hop are included as subjects, with empty sampled outgoing lists because their next frontier was never queried. The graph identity uses typed identifiers such as `ACCOUNT:…` and `DEVICE:…`. [Graph sample traversal](../../signal-oracle/src/main/java/io/bankstream/oracle/GraphSample.java) · [Graph bounds](../../signal-oracle/src/main/java/io/bankstream/oracle/GraphBounds.java)

The worker sets the graph’s truncation flag when it drops observations above the per-origin cap or rejects new vertices at the vertex budget. Output signals also inherit the upstream seed’s `truncated` flag. The time and hop boundaries apply even when `truncated` is false. The built-in target lists have a separate eight-row limit per target algorithm and seed. A target outside those eight can be absent while the flag remains false. The display also keeps a sample, so a row in the modal represents evidence for that algorithm in the run. [Graph coverage and output limits](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java) · [Dashboard evidence collection](../src/main/java/io/bankstream/demo/DemoEvidence.java)

### Edge weights

The built-ins that use weights derive them from relationship confidence and edge age. Let `age = seed.eventTime − edge.eventTime`. Each retained observation receives `confidence × e^(−ln(2) × age / lookback)`. An observation at the cutoff gets its full confidence weight. An observation at the start of the one-lookback window gets half. Amount and currency are present in transaction evidence and play no part in this weighting formula. Landmark hop distance uses the sampled topology directly. [Weighting implementation](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java)

| Relationship | Base confidence |
| --- | ---: |
| `TRANSFER` | 0.95 |
| `SHARED_CARD` | 0.85 |
| `SHARED_DEVICE` | 0.60 |
| `SHARED_IP` and `SHARED_MERCHANT` | 0.15 |
| Other observed relationship types | 0.25 |

These are configured-in-code heuristic weights. A repeated transaction observation can contribute another arc within the sample cap. Use a comparison within one seed, scope, window, and sample when explaining relative scores.

## Read each Oracle observation

The five summary algorithms report on the **seed**. Target algorithms put the reached subject in `subjectId`. They inherit the seed’s cutoff, revision, scope, and nullable `transactionId`. The seed cutoff is the observation’s `eventTime`. It can be a pane boundary for fan-in even when the contributing events occurred earlier. Evidence combines the relevant graph path or retrieved neighbor with the upstream seed’s evidence, deduplicated and limited to 24 entries. Use cutoff, scope, and supporting evidence together when relating a result to its Flink seed. Use the graph topic for individual signal records and the Oracle tab for the captured examples. [Signal construction](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java) · [Signal contract](../../signal-contracts/src/main/java/io/bankstream/contracts/Signal.java)

### Taint propagation and Taint target

The seed starts with unit score. For each hop, the worker takes `previous path score × edge weight × 0.5` and retains the strongest surviving path to each target at that hop. It also retains the best score per target across all evaluated hops. Paths whose score falls below `0.01` are pruned. A return arc to the seed is skipped so it cannot reinforce the starting score. Iteration stops at the hop cap or an empty frontier. [Taint propagation implementation](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java)

| Output | Fields | Interpretation and downstream use |
| --- | --- | --- |
| Taint propagation (`GRAPH_TAINT`) | `maxPropagatedScore`, `reachableSubjects` | Shows the peak surviving path score and the number of unique targets with a surviving score. The graph evidence traces the peak-score path. Use this summary for a seed-level view of propagation strength. |
| Taint target (`GRAPH_TAINT_TARGET`) | `propagatedScore` | Shows the strongest surviving path score for this target. The output supplies up to eight targets, sorted by decreasing score and then subject ID. Use the evidence sequence to explain how the target is related to the seed. |

For two fresh transfers in succession, the first-hop score is `1 × 0.95 × 0.5 = 0.475`. The two-hop score is approximately `0.226` before any age decay. A smaller score can reflect extra hops, older observations, or weaker relationship types. Treat the result as a propagation heuristic. [Example verified in the graph test](../../signal-oracle/src/test/java/io/bankstream/oracle/OracleGraphAnalyticsTest.java)

### Landmark distance and Landmark target

The seed acts as the landmark. The first-visit distances from breadth-first search count the minimum number of hops along permitted paths in the retained sample. A path can include transfer and shared-identifier links. Distance is a count of links. The predecessor edges are the explanation of one shortest observed path. [Landmark implementation](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java) · [Path reconstruction](../../signal-oracle/src/main/java/io/bankstream/oracle/GraphSample.java)

| Output | Fields | Interpretation and downstream use |
| --- | --- | --- |
| Landmark distance (`GRAPH_LANDMARK_DISTANCE`) | `landmarkReach`, `oneHopSubjects`, `maxObservedDistance` | Counts reached subjects other than the seed, direct subjects, and the number of hops to the farthest reached subject. Evidence shows the stored path to one farthest subject. Use this for a seed-level view of the reachable area. |
| Landmark target (`GRAPH_LANDMARK_TARGET`) | `distanceFromSeed` | Reports the distance in hops from the seed to this subject. Up to eight nearest targets are emitted, with subject ID breaking distance ties. Use the distance and path when prioritizing which relationships to inspect. |

For example, the path from a hub through one recipient to a terminal account has distance two. Another seed may reach the same account through fewer hops. Interpret the difference in the context of each seed and its sampled coverage.

### Personalized PageRank and PageRank target

The algorithm starts with all mass on the seed. Each round puts `0.15` restart mass directly on the seed and spreads `0.85` of each vertex’s previous mass. For a vertex with sampled outgoing arcs, the spread is proportional to the arcs’ weights divided by that vertex’s total outgoing weight. A vertex with an empty sampled outgoing list returns its share to the seed. This also applies to vertices reached at the hop boundary. The algorithm stops after the round budget or when the sum of absolute changes in scores is at most `0.0001`. The iteration residual gives a convergence check separately from the graph’s coverage flag. [PageRank implementation](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java)

| Output | Fields | Interpretation and downstream use |
| --- | --- | --- |
| Personalized PageRank (`GRAPH_PERSONALIZED_PAGERANK`) | `seedRank`, `maxNeighborRank`, `l1Residual`, `iterations` | Summarizes the seed’s mass, highest mass among non-seed subjects, and convergence information. “Neighbor” in the field name means a non-seed subject anywhere in the sample. Evidence shows a shortest sampled path to the top subject. |
| PageRank target (`GRAPH_PAGERANK_TARGET`) | `personalizedRank`, `l1Residual` | Gives a target’s rank and the residual for that seed calculation. Up to eight non-seed targets are emitted in descending rank order, with subject ID breaking ties. Use this for relative prominence under a shared seed and scope. |

A vertex can rank highly through repeated or converging paths. A single outgoing observation can carry all of a vertex’s outbound share because weights normalize within that vertex. Compare ranks within the same sample and examine the residual when the worker exhausts the iteration budget. A rank of `0.2` means about 20 percent of the modeled mass in that sample. Use taint and landmark distance to answer complementary questions about strongest paths and topological proximity.

### Temporal community label

`GRAPH_TEMPORAL_LABEL` starts with each sampled vertex labeled with its own ID. In each round, a vertex collects weighted votes for its outgoing neighbors’ current labels. The vote needed to displace its current label includes the current label’s votes plus a retention margin of 10 percent of total outgoing weight. The best competing label must beat that threshold strictly. Equal-weight best votes favor the lexicographically greater label. Updates happen in subject-ID order and later vertices can use changes made earlier in the round. The worker stops at a round with zero changes or at the round budget. [Temporal labels implementation](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java)

The seed-level output contains `localCommunitySize`, the number of sampled vertices that finish with the same label as the seed, including the seed. `changesLastRound` and `iterations` describe stability. A positive final change count indicates that assignments were still moving when the budget ended. Evidence is the sampled predecessor path to the subject represented by the seed’s final label, where such a path exists. The signal exports the size and stability fields. Use them as local grouping features tied to the seed, cutoff, and retained graph. A size of one is an ordinary singleton result.

### Structural embedding and Oracle nearest-neighbor distance

Each sampled vertex gets an initial signed 32-dimensional vector. The implementation hashes its entity type, a coarse bucket of outgoing observation count, and each outgoing relationship and target-type pair into the vector. Relation contributions use the time-decayed arc weights. Each of two mixing passes starts again from the vertex’s initial vector and adds half of its neighbors’ previous vectors, normalized by outgoing weights. The seed’s final vector summarizes its local structure. Signed hashing and fixed dimensionality compress many observations into the same representation. [Structural embedding implementation](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java)

`GRAPH_EMBEDDING` publishes `embeddingDimensions`, which is 32, and `localStructureNorm`, the Euclidean magnitude of the constructed seed vector. The norm reflects the combined contributions inside the vector and is useful for describing embedding magnitude. When vector lookup is enabled and the norm is positive, Oracle stores the seed’s 32-element `FLOAT32` embedding under its subject ID. A stored subject vector is replaced only by a strictly newer cutoff. The query compares the freshly computed seed vector against other stored subjects whose cutoff is at or before this seed’s cutoff. This corpus consists of previously evaluated graph seeds, including eligible subjects from earlier runs if the Oracle volume was retained. [Oracle vector storage and comparison](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java) · [Embedding table](../../signal-oracle/src/main/resources/oracle/schema.sql)

If Oracle returns a candidate, the **same** `GRAPH_EMBEDDING` record also has `nearestOtherSubjectCosineDistance` and includes the candidate subject ID in the evidence. The dashboard exposes that field as **Oracle nearest-neighbor distance**, with check ID `ORACLE_ANN`. A smaller cosine distance means the two vectors point in more similar directions. Distance near zero shows high similarity for this representation. Use it to compare subjects’ retained graph structures. A missing distance can occur when the lookup is disabled, the vector norm is zero, or the database has no eligible other subject yet. [Dashboard distance-check mapping](../src/main/java/io/bankstream/demo/DemoEvidence.java) · [Oracle cosine distance](https://docs.oracle.com/en/database/oracle/oracle-database/26/vecse/vector_distance.html)

Oracle’s SQL requests one result using cosine distance and approximate search with target accuracy 90. The default demo setup skips index installation. Without a usable vector index, Oracle returns the exact nearest eligible result. If you enable the optional HNSW index, the optimizer can choose approximate index search when the query and index qualify. The dashboard field confirms a returned distance. Search execution mode is determined by the Oracle plan. [Oracle row limiting and approximate vector search](https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/SELECT.html) · [Optional HNSW index definition](../../signal-oracle/src/main/resources/oracle/vector-index.sql)

## How Oracle outputs affect downstream processing

1. **One seed can create many observations.** An active seed with more than one vertex in its sample can yield five built-in summaries and up to eight findings for each of the three target algorithms. A seed with no retained neighbor can finish with zero built-in graph signals. A service-loaded warm detector can add findings of its own using the same sample, subject to the extension’s target budget. The dashboard’s built-in checks follow the fixed catalog above. [Built-in and extension execution](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java) · [Warm detector interface](../../signal-oracle/src/main/java/io/bankstream/oracle/WarmGraphDetector.java)
2. **Results are staged durably.** The worker builds a stable graph signal ID from the algorithm and the SHA-256 hash of the seed signal ID and output subject, separated by a NUL character. A row lock checks that the seed revision still matches. Oracle writes the new results to the outbox and advances the seed’s work revision in one transaction. If a newer seed revision removes a previously emitted result from the result set, the outbox stages an `active=false` retraction with the same signal ID, the new revision, and an empty feature map. An inactive seed supplies an empty result set and can therefore retract its previous results. [Outbox and retraction SQL](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java)
3. **Kafka delivery is asynchronous.** The worker publishes outbox rows by sequence number to `signals.graph.v1`, keyed by signal ID, then marks each row after its Kafka acknowledgement. A publish-and-retry can repeat an identity and revision. The Oracle projection records signal revisions and tracks the latest revision per signal ID. The dashboard’s graph-topic count can advance before the separate **Oracle signal lookup** confirms the persisted record. [Outbox relay](../../signal-service/src/main/java/io/bankstream/service/GraphWorker.java) · [Kafka projection](../../signal-service/src/main/java/io/bankstream/service/KafkaProjection.java)
4. **The feature view combines streams by subject.** It consumes online and graph results and keeps the latest eligible observation per algorithm and scope. Seed summaries enrich the seed account. Target rows enrich the target subject, which may be an account or a typed identifier. Results from different seeds can share one target’s algorithm and scope, and the feature view selects a representative using its event-time and signal-ID ordering. Keep the individual graph records when you need the full set of seed contributions. A newer revision of the same family winner can retract it and remove it from the emitted vector. The Oracle features API independently selects a latest active signal per algorithm and scope, so a different active signal ID can still be available through that API. [Feature view state and ordering](../../signal-flink/src/main/java/io/bankstream/flink/view/FeatureView.java) · [Oracle feature query](../../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java) · [Pipeline and downstream contracts](pipeline.md)

## Interpret a guided run

1. Open a **Fan-in** observation in **Flink** and note its collecting account, scope, cutoff, and input evidence. The fixture creates two analogous collection and forwarding hubs. In each hub pattern, three payers send to the hub, the hub forwards to three recipients, and one recipient forwards again. This supplies a default seed and outward edges for neighborhood analysis. [Guided fixture](../src/main/java/io/bankstream/demo/Scenario.java)
2. In **Oracle graph**, compare **Landmark target** and **Taint target** for subjects where the seed and target match. A two-hop settlement example can appear in both. The landmark value measures the number of edges. Taint also incorporates relationship weights, recency, and the per-hop damping factor.
3. Open **PageRank target**, inspect the scope and residual, and compare the rank against other targets for that seed. Then open **Temporal community label** for the seed to see how many sampled subjects shared a final label and whether the last round stabilized.
4. Inspect **Structural embedding** and **Oracle nearest-neighbor distance**. With both hubs evaluated in a clean run, one hub can provide an eligible comparison vector for the other. The nearest result in a retained volume can come from an older run.
5. In **Pipeline**, open **Oracle property graph query** for a bounded, single-origin neighborhood check. The dashboard queries `hub-a` on a guided run, or the first posted sender on a custom run, and requests up to 20 rows over a run-related time window. That sample uses the neighborhood API’s own origin and cutoff. Inspect a graph signal’s `subjectId` and `eventTime` when comparing it to the API row sample. Use **Oracle signal lookup** to confirm that the graph signal independently returned from Oracle has the matching ID and at least the Kafka revision. [Dashboard Oracle probes](../src/main/java/io/bankstream/demo/DemoRunner.java) · [Oracle API endpoints](../../signal-service/src/main/java/io/bankstream/service/SignalQueryController.java)

When graph observations are sparse, check for a qualifying Flink seed first. Next inspect whether edge projections have caught up and whether the seed has outgoing or shared-identifier paths within the seed cutoff. Allow for the settle delay, queued work, and Kafka acknowledgement. For a distance-only gap, check whether lookup is enabled and a second eligible subject has been assessed. The sample, result cap, and observation deadline all affect what appears in a run. [Dashboard troubleshooting](dashboard.md) · [Deployment and vector settings](../README.md)
