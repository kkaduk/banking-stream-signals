# Transaction Stream Lab | From dashboard to decision

Use this guide to reproduce a result, read every stage and decide what to check next. The lab follows a single run through a deployed transaction pipeline. A green check establishes that the observer saw an example. A customer investigation requires the current versions and the contracts in force at each payment time.

| Start here | Use it to answer |
| --- | --- |
| [Control-by-control reference](dashboard.md) | What does each button, preset, counter, status, tab, column and dialog mean? |
| [Eight processing steps](pipeline.md) | Which record was accepted, where did it go and when should I expect the next result? |
| [Flink rules](flink-detectors.md) | Which inputs, thresholds, timers, boundaries and scopes produced the ten online signal types? |
| [Graph rules](oracle-detectors.md) | How did the worker choose its sample and compute the eight graph signal types and optional similarity? |
| [Customer profile](../../signal-oracle/customer-profile.md) | Who held the account or card then, and what is visible today? |
| [Architecture and reconciliation](../../docs/architecture/enterprise.md) | How do I verify every emitted revision and prepare for scale or failure? |

## First read of the screen

```text
Banking stream signals                            Flink jobs   Service metrics
Transaction Stream Lab                          Run guided scenario / Stop run
Run status and message       Published    Canonical    Observations    Producer rate
Transaction input       |    Overview    Flink    Pipeline    Coverage    Oracle graph
Generate                |    Kafka input     Coverage    Flink detection   Oracle graph
Single JSON             |    Partition activity     or    stage counters and jobs
JSON Lines              |    Observed signals      or    observation rows
Form feedback           |    Service status and progress on Overview
Input transaction sample                         Run ID and latest input time
```

1. **Check the system.** Open Overview. The service line reports connectivity and readiness. Inspect both running Flink jobs, `bankstream-transaction-signals` and `bankstream-feature-view`. Reaching the job overview with no matching jobs proves only that the Flink endpoint responded. Open **Flink jobs** to inspect actual checkpoint progress. **Service metrics** opens process-wide counters.
2. **Choose the experiment.** Run the guided scenario for broad coverage, Generate for load shape, Single JSON for an individual revision or JSON Lines for relationships between payments. Separate isolated submissions get different namespaces. Put interacting payments in one file.
3. **Read across the top.** Published counts acknowledged input records. Canonical counts accepted revisions seen downstream. Observations counts satisfied checks. Producer rate is an average over publication. Those four numbers answer different questions.
4. **Read down the right side.** The four stage buttons change tabs. The partition bars compare raw sends. The signal buttons and check rows open samples. The horizontal progress bar means check coverage for a guided run and publication progress otherwise. A full custom bar can precede every graph result.
5. **Inspect one row.** Read subject and scope, time, units and truncation. Expand Raw evidence and record ID, revision, active flag and evidence IDs. Compare these with the bottom input table. Use the full prefixed IDs for API and database reads.
6. **Check the decision boundary.** A pattern can justify opening a case. Verify account purpose, direction, ownership and corrections before taking action. Multiple outputs can describe the same money.

## A reproducible five-record investigation

Upload [card-collection.jsonl](../src/test/resources/card-collection.jsonl) in **JSON Lines**, leave **Isolate replay and shift event time** checked and select **Upload and run**. All amounts are PLN. The file deliberately uses the same token K9 on three sending accounts. Use these synthetic identifiers only. [DemoFixtureIT](../src/test/java/io/bankstream/flink/DemoFixtureIT.java) exercises the file with the actual Flink providers, one Union-Find shard and in-memory graph analysis. The deployed run has real scheduling, partition routing, checkpoints and database lag.

| Time from first event | Input | State change |
| --- | --- | --- |
| 0 s | T1, A → B, 100.00, K9 | B has one payer. K9 is associated with A. |
| 0 s | T1, identical revision | The broker acknowledges another record. The retained revision prevents a second posting. |
| 10 s | T2, D → B, 10.00, K9 | Two different payers, two accounts associated with K9. |
| 20 s | T3, E → B, 5.00, K9 | Both distinct counts reach three. Wait for the pane to close. |
| 120 s | T4, B → C, 90.00 | Only T1 is similar enough to T4. The relay on B has a ratio of 0.9 and lasts 120,000 ms. |

### Results to reconcile

Assume all four unique postings are eligible and in one pane, no other traffic for these tokens and the demo's single connectivity shard.

| Display | Expected value | Explanation |
| --- | --- | --- |
| Decisions / First posts / Coverage issues | 5 / 4 / 0 | Open Coverage to see four accepted postings and one duplicate. The independent audit covers all runs. |
| Published / Canonical / Rejected | 5 / 4 / 0 | A duplicate is skipped without becoming a rejection. Closing markers are separate. |
| Edge changes | 7 | Four transfers plus three card associations. None is a device link. |
| Bounded adjacency | 4 | Four different senders each acquire one new retained recipient. |
| Time-bucketed Union-Find | 4 | In time order, size 3 and size 4 trigger in each of two epochs. The representative and trigger transaction may vary with arrival order. |
| Transaction velocity | 2 | B incoming and K9 associated accounts each have three postings and 11,500 minor units. These are two views of **115 PLN**. |
| Fan-in / Shared identifier | 1 / 1 | B has three payers. K9 appears with three sender accounts. The count of legal holders remains unknown. |
| One-hop neighborhood sketch | 2 | One estimate accompanies each distinct-count finding. Estimates need not equal three. |
| Rapid relay | 1 | B is the subject. T1 and T4 are supporting references. |
| Online signals | 15 | Sum of the seven observed algorithm counts. Fan-out, two-hop sketch, cycle and decline-to-post are absent. |

The two default starting observations are the relay and fan-in. Both start at B. With the full sample available B reaches C directly. A, D and E paid **into** B. They are not outward destinations. K9 was supplied by the payers, so the path B → K9 cannot be inferred. For this isolated graph each seed can produce five summaries and three target records for C. Expect up to 16 distinct built-in graph occurrences in this example. Redelivery can raise transport counts. A missing edge at evaluation can leave a seed with zero results. ANN may find another stored subject or no eligible candidate. The same seed subject is excluded.

The Oracle property graph check starts at the **first posted sender A**. When the dashboard receives the first active seed, it switches its query to B and discards any earlier sample from A. Look for B → C. The combined profile can retain several scoped features while replacing a prior result in the same family. Do not prescribe an exact vector publication count.

### Repeat with one change

| Change | Expected difference |
| --- | --- |
| Change T4 to 64.99 PLN | Similarity with T1 falls below 0.65. The rapid relay disappears. Fan-in still qualifies and can initiate follow-up. |
| Change T3 to EUR | The PLN pane has two distinct payers, EUR has one. The two threshold-based findings and their associated velocity and sketch rows disappear. The PLN relay still qualifies. |
| Omit K9 from T3 | B still has three payers. The card now has two associated senders and fails the three-account test. One fewer edge is emitted. |
| Append T4 revision 2 with `REVERSED` and a later time | The transfer is deactivated. The earlier Flink match remains historical. Graph sampling can differ depending on when the projection applied the reversal. |

## From each processing step to the next

| Step | Evidence to inspect | How to read an apparent discrepancy |
| --- | --- | --- |
| 1. Submit | Form feedback, Input transaction sample, run ID | An accepted upload passed validation. A record can be visible in the prepared sample before acknowledgement. Single JSON prefers a chosen file over pasted text. |
| 2. Publish | Pipeline → Kafka producer acknowledgements, partition counts, bytes | The publisher batches and waits for acknowledgements. Bytes exclude Kafka framing. A target rate is a pacing request. Closing clocks are separate from submitted records. |
| 3. Validate | Lifecycle and deduplication, Rejected or late records | An equal or lower revision is ignored within retained state. Invalid input may be rejected before publication. A late valid revision can update the canonical record and edges while also producing a rejection. Published minus Canonical is not a rejection count. |
| 4. Detect | Flink → Online signals, Watermark markers, individual rows | Watermarks advance with valid event time. Windows close on timers. The committed observer sees results after successful checkpoints. Inspect the actual operator watermark if markers arrived but windows remain open. |
| 5. Project | Graph edge projection or deactivations, Oracle property graph query | Edge changes are Kafka events. The Oracle query is a separate filtered read. Check subject, direction, latest edge state and query bounds before comparing. The first nonempty API sample may predate projection catch-up. |
| 6. Enrich | Oracle graph → Graph signals, Sampled edges, algorithm rows | Check an eligible seed, then the seed cutoff, outgoing or shared relationships, worker delay and outbox. Algorithm tiles need only the committed graph topic. Sampled edges come from the separate API probe. |
| 7. Confirm persistence | Pipeline → Oracle signal lookup | The guided probe selects a taint summary. Custom uses the first sampled active graph result. The API must return the same ID at an equal or higher revision. Check the returned active flag. |
| 8. Assemble | Combined online and graph vector or Materialized feature vector | Guided requires a vector with both categories. Custom can show an earlier single-category vector until a combined sample arrives. Read each member's timestamp and scope. No count on this screen proves every occurrence was archived. |
| 9. Attribute | [Oracle SQL queries](../../signal-oracle/customer-profile.md) | Copy the full transaction ID and use the actual replay event time. Historical membership and current instrument context answer separate questions. The dashboard has no customer registry editor or customer tab. |

## Detector decisions and downstream use

Each enabled Flink branch sees the same timely lifecycle stream. One detector's display order does not imply it triggered the next. All emitted observations can enter the signal journal and subject feature job. Only the two indicated online types initiate graph work by default. The matrix gives the key interpretation. Follow the linked references for exact feature names, timing, configuration and numerical examples.

| Online UI row and wire ID | Implementation decision | What changes downstream |
| --- | --- | --- |
| Transaction velocity · `VELOCITY` | ≥3 postings per subject, role and currency in an aligned five-minute pane. Sum minor units. | Preserve inbound and outbound separately. A high count can involve one counterparty. |
| Fan-in · `FAN_IN` | ≥3 distinct senders for one receiver and currency in that pane. | **Graph seed** at pane end for the receiver. Compare the summary with same-pane volume. |
| Fan-out · `FAN_OUT` | ≥3 distinct receivers for a sender. | Review dispersion against its incoming activity. It does not establish a matched path. |
| Shared identifier · `SHARED_IDENTIFIER` | ≥3 sending accounts on the same typed token in a currency pane. | Attach to the token. Use actual contracts for identity. Associations already exist in CDC below threshold. |
| One-hop neighborhood sketch · `NEIGHBORHOOD_SKETCH` | Estimate distinct neighbors with 128 registers. Emit alongside the qualifying diversity result. | Preserve directional scope and read the relative standard error. The sketch is an estimate even while the exact list fits. |
| Two-hop neighborhood sketch · same ID | Count distinct endpoints of qualifying two-leg paths by initial sender and second-leg pane. Threshold the rounded estimate. | Store under `TWO_HOP_RELAY:<currency>`. A one-hour path can contribute even without a ten-minute relay. |
| Bounded adjacency · `BOUNDED_ADJACENCY` | New retained outgoing neighbor over 24 hours, oldest eviction above 128. | Review recipient novelty and evidence. Prior history outside the retained set can change the interpretation. |
| Decline followed by a posted transfer · `TEMPORAL_CEP` | Consume the latest eligible decline on first strictly later sender posting within five minutes. | Inspect both IDs. No requirement for matching card, beneficiary, currency or amount. |
| Rapid relay · `RAPID_RELAY` | A → B → C with increasing times, three accounts, same currency, positive amounts with min/max ≥0.65 and elapsed ≤10 min. | **Graph seed** at second leg for B. Keep individual occurrences. Multiple pairs compete for one unscoped profile slot. |
| Three-transfer cycle · `CIRCULAR_TRANSFER_3` | A qualifying pair within one hour closes C → A later and within an hour of the first payment. Closing and first amounts must also meet 0.65. | Review three ordered IDs on A. The pair need not qualify as rapid. |
| Time-bucketed Union-Find · `TIME_BUCKETED_UNION_FIND` | Union non-self connections by receiver shard in fixed hourly and daily forests. Emit at first reach of three and higher power-of-two crossings. | The representative's observation describes a fragment. Do not sum fragments, overlapping epochs or successive thresholds. |

[Implementation and state limits for all Flink providers](flink-detectors.md) · [Window closure and correction semantics](pipeline.md)

The graph worker uses active edges in a 24-hour lookback. It follows outgoing transfers and traverses associations in either direction. A sample with an additional vertex triggers the five built-in summaries even without a high-risk threshold. Taint, distance and rank can each publish up to eight additional subjects. Defaults limit expansion to two steps, 128 vertices and 32 observations per expanded vertex.

| Oracle graph UI row and wire ID | Calculation | Use in a case |
| --- | --- | --- |
| Taint propagation · `GRAPH_TAINT` | Starting at 1, each step multiplies by a decayed relationship weight and 0.5. Discard values below 0.01 and returns to origin. Keep strongest path. | Compare peak strength and number reached. A fresh transfer contributes 0.475. It is not a fraud probability. |
| Taint target · `GRAPH_TAINT_TARGET` | Highest propagated score for each selected target. | Follow its strongest path in that target's profile. |
| Landmark distance · `GRAPH_LANDMARK_DISTANCE` | Breadth-first traversal measures reach, direct contacts and maximum shortest distance. | Assess breadth within the sample. The example path leads to one farthest subject. |
| Landmark target · `GRAPH_LANDMARK_TARGET` | Publish nearest targets by hop count. | Distinguish two transfers from one shared-device route over two links. |
| Personalized PageRank · `GRAPH_PERSONALIZED_PAGERANK` | Restart 0.15 at the seed, distribute 0.85 proportionally, return dangling mass to the seed. Stop by 10 rounds or L1 change ≤0.0001. | Read rank, residual and iterations together. Several paths can reinforce a result. |
| PageRank target · `GRAPH_PAGERANK_TARGET` | Rank other subjects relative to the same seed. | Prioritize exploration within this sample. The evidence path cannot explain all contributions. |
| Temporal community label · `GRAPH_TEMPORAL_LABEL` | Weighted outgoing neighbor votes with a 10% retention bonus, updated in identifier order until stable or capped. | Read group size and final changes. A device can be a member. No membership roster or durable community ID is emitted. |
| Structural embedding · `GRAPH_EMBEDDING` | Hash type, degree class and local structure into 32 dimensions and mix neighbor vectors twice. | Compare structural descriptions. Norm alone is not similarity. |
| Oracle nearest-neighbor distance · same embedding ID | Optional cosine comparison with one other eligible stored vector at or before the cutoff. | Smaller means more similar. The neighbor token can appear in evidence. No additional finding or threshold is implied. |

[Graph scoring, sampling, target selection and publication](oracle-detectors.md)

## Reading a discrepancy without guessing

- **Two counts look identical.** The two sketch rows share one wire algorithm. The ANN row reuses the embedding. The browser displays the count for the underlying algorithm, including matching deliveries, before the active sample filter. Do not sum the rows.
- **The dialog does not change as counts rise.** The observer keeps the first matching active example per check. A later correction or withdrawal need not replace that example. Use the API and revision history to establish current state.
- **The account is absent from the sample table.** Only the first 40 input records are kept for display. Copy full evidence IDs and look up the source. A bounded list is not proof of absence.
- **Markers are complete but a graph row is missing.** A custom run with an active seed waits for at least one active graph result or the capture deadline. Other graph results can arrive after the quiet period. Read the oldest pending work and the outbox before rerunning.
- **The same file gave different results.** Replay shifts all times by a common offset. It preserves durations but can move events across five-minute, hourly or daily boundaries. Namespacing also changes hashes, sketch estimates and tie breaks. Without isolation, older state and the live watermark can suppress results.
- **A result appears unrelated.** Run filtering uses typed subject prefixes or matching transaction/evidence IDs. Rejection attribution uses raw partition offset spans. Other writers inside those spans can contaminate a demo. Use a dedicated test stream and do not enter production identifiers.

## Implementation map

[HTML layout](../src/main/resources/web/index.html) and [browser behavior](../src/main/resources/web/demo.js) define controls, rendering and formatting. [DemoMain](../src/main/java/io/bankstream/demo/DemoMain.java) routes requests. [StreamInput](../src/main/java/io/bankstream/demo/StreamInput.java) validates and generates input. [StreamRouting](../src/main/java/io/bankstream/demo/StreamRouting.java) chooses partitions and rewrites tokens. [DemoRunner](../src/main/java/io/bankstream/demo/DemoRunner.java) publishes, observes and probes. [DemoEvidence](../src/main/java/io/bankstream/demo/DemoEvidence.java) filters, counts and retains samples. [DemoSystem](../src/main/java/io/bankstream/demo/DemoSystem.java) supplies readiness and job snapshots.
