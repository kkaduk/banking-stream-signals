# Banking Stream Signals for business users

Banking Stream Signals helps transaction monitoring teams spot patterns as payments arrive, decide which activity deserves review, and trace each finding to the transactions that contributed to it. It uses the transaction feed as its evidence source. A downstream monitoring workflow can combine those findings with business rules, customer context, and analyst judgment before deciding what action to take.

## What business users gain

| Business goal | What the application provides | How a user benefits |
| --- | --- | --- |
| Identify activity worth reviewing sooner | Streaming detectors surface high activity, money converging on one account, rapid onward transfers, cycles, and repeated use of observed identifiers. | A monitoring team can prioritize an account or payment sequence while the activity is recent. |
| Explain why a pattern was flagged | A signal identifies the account or other subject, the pattern, its effective time and scope, and supporting evidence IDs. It indicates when detection or evidence limits affected the result. | An investigator can open the finding, trace it to supporting activity, and explain what the rule observed. |
| Investigate related activity | Selected signals trigger follow-up analysis of the Oracle transaction graph. It can identify nearby entities, show paths, or describe how strongly entities are connected within the sampled neighborhood. | An investigator can follow the relevant payment path and decide which additional parties to review. |
| Use the same evidence in existing workflows | The backend publishes individual findings and a compact summary per entity. A read API retrieves current observations and bounded neighborhoods. | A monitoring platform can apply its own prioritization rules while investigators look up the evidence independently. |
| Adapt as monitoring priorities change | New detection rules can use the existing intake, evidence format, and delivery interfaces. | A business owner can commission a new pattern and have it evaluated alongside existing ones in the same workflow. |

[Detection families and consumer interfaces](logical.md) · [Detector extension points](development.md#change-an-extension-point)

## How the system delivers those outcomes

```mermaid
flowchart LR
    P["Transaction activity"] --> K["Kafka receives transactions"]
    K --> F["Flink detects patterns"]
    F --> S["Initial findings"]
    F --> O["Oracle stores activity and relationships"]
    S --> G["Follow-up analysis of selected findings"]
    O --> G
    S --> D["Monitoring and investigation"]
    G --> D
    O --> Q["Read API for evidence and neighborhoods"]
    Q --> D
```

1. **Receive and check the activity.** Kafka holds the incoming stream. Flink checks transaction records and uses their identifiers and revision numbers to recognize retries and changes. Records that need attention carry a rejection reason and a reference to their source.
2. **Detect patterns as evidence arrives.** Flink uses the time the transaction occurred to match sequences and count activity in time windows. A sequence can qualify once its required transactions arrive. A window-based finding becomes available after enough time has passed in the stream to close the window and the result has been committed.
3. **Add relationship context.** The Spring service stores accepted transactions, current relationships, and findings in Oracle. For selected starting findings, the graph worker examines a limited neighborhood of connected activity. Graph context arrives separately, after the relevant records have reached Oracle and the worker has assessed the finding.
4. **Deliver evidence for review.** Downstream systems can subscribe to findings or use the latest summary per entity. The read API lets users retrieve the individual finding and inspect the associated graph neighborhood. The downstream workflow owns review priorities, investigation outcomes, and any payment or account action.

A correction can change the current graph while an earlier detection remains in the historical record of what the system observed. Read the finding's time and revision alongside the current activity. Shared device or network identifiers describe associations observed in the feed. A finding about a bounded neighborhood describes the portion the system examined. [Processing, freshness, and recovery](process.md)

## What an investigator would see

Suppose three distinct accounts send payments in the same currency to account B in one five-minute window. B quickly sends a comparable amount onward to account C. With the default threshold and qualifying timing, the system can show a **fan-in** finding for B and a **rapid relay** for the relevant two-transfer sequence.

Open the findings and check the time window, counterparties, and supporting transaction references. The relay links the incoming and outgoing payment references, and the same incoming payment can also contribute to fan-in. Use those references to look up payment details in the source system. If graph analysis is enabled and eligible outgoing relationships are available at the finding's cutoff, the follow-up can add path evidence for C or other reachable accounts. An investigator can then compare this activity with expected collection or settlement behavior before deciding whether to escalate. [Worked backend scenarios](scenarios.md#s1-posted-transactions-produce-online-evidence) · [Inspect findings in the guided demo](../../signal-demo/README.md#run-and-present-the-scenario)

## How to verify business fit

The guided demo is a practical walkthrough of the implemented flow. It uses synthetic transactions with expected signals so users can inspect detection, graph evidence, and a correction. For production sign-off, the business and operations teams can use the same flow with approved representative data and agree on the following acceptance checks.

| Acceptance question | What to demonstrate or measure |
| --- | --- |
| Do we catch the patterns that matter? | Use labeled cases with known expected patterns and legitimate lookalikes. Measure the share of known cases surfaced and the share of reviewed findings that merit follow-up, by detector and payment segment. |
| Does the evidence help someone act? | Ask analysts to trace a sample finding to its supporting transactions, explain what triggered it, and record a reasoned decision. Compare time to reach that decision and the share of cases with traceable evidence against the existing workflow. |
| Do findings arrive within the business window? | Agree on an acceptable delay for initial findings and a separate delay for graph context. Measure median and 95th-percentile delay from the qualifying event or window end to the downstream consumer. Test sustained traffic, peak bursts, and activity concentrated on a small number of accounts. |
| Do corrections and interruptions preserve a usable record? | Replay a duplicate and a reversal, then test a service interruption and catch-up. Check that repeated deliveries do not create repeated review items in the integrated workflow. Confirm that investigators can distinguish historical findings from current graph evidence and that operations can see stale data. |
| Can the existing workflow use the output? | Demonstrate one complete handoff to the monitoring or case system, including the subject, reason, evidence reference, time, and latest revision. Confirm who owns investigation and escalation and how analysts retrieve evidence. |

Set numeric targets from the existing workflow and the expected production workload. The demo shows that known inputs can produce traceable findings. The acceptance checks establish whether those findings arrive fast enough, remain useful under load, and improve the team's review process. [Operational checks and metrics](process.md#runtime-observation) · [Recovery and peak traffic scenario](scenarios.md#s5-a-processing-interruption-isolates-backlog-and-restores-state)
