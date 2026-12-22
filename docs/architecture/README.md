# Banking Stream Signals backend architecture

Banking Stream Signals turns transaction lifecycle events into detector observations, graph findings, and per-entity feature vectors. It publishes these records through Kafka and exposes Oracle projections through a read-only API. Flink maintains the event-time detector state. A Spring Boot process independently projects Kafka records into Oracle and can run seed-driven graph analysis.

For transaction monitoring teams and sponsors, the [business overview](business-overview.md) explains what the system delivers, how to interpret a finding, and how to verify business fit.

For the current rollout and migration steps, read the [delivery and recovery runbook](operations.md). For capacity calculations, failure scenarios and signal reconciliation, see the [enterprise review](enterprise.md). The [customer model](../../signal-oracle/customer-profile.md) adds SQL-only transaction attribution and current customer views. The [dashboard field guide](../../signal-demo/docs/field-guide.md) follows the corresponding observations through the UI.

The architecture uses Philippe Kruchten's **4+1 view model**. The four views describe responsibilities, runtime behavior, source organization, and deployment. The scenarios show how those views work together under normal processing and failure. The original views describe the combined deployment. The operations guide covers split deployments and recovery controls. [Kruchten's 4+1 architecture paper](https://arxiv.org/abs/2006.04975)

| View | Question it answers | Primary readers |
| --- | --- | --- |
| [1. Logical view](logical.md) | What does each backend subsystem and class do, and how do the concepts relate? | Engineers, architects, and data consumers |
| [2. Process view](process.md) | How do asynchronous jobs exchange data, hold state, commit results, and recover? | Stream engineers, service engineers, and operators |
| [3. Development view](development.md) | How is code organized, built, tested, and extended? | Maintainers and release engineers |
| [4. Physical view](physical.md) | Where do the jobs, service, broker, and database run, and where does durable state live? | Deployment and platform engineers |
| [+1. Scenarios](scenarios.md) | What can an operator or consumer expect for detection, revision, graph work, API queries, and failures? | Reviewers, integrators, and test engineers |

## Class catalogs

The module catalogs describe the original class relationships. These additional entry points cover the delivery and recovery changes.

| Module catalog | Delivery and recovery types |
| --- | --- |
| [Contracts](classes-contracts.md) | [InputDecision](../../signal-contracts/src/main/java/io/bankstream/contracts/InputDecision.java) records lifecycle outcomes. [CoverageIssue](../../signal-contracts/src/main/java/io/bankstream/contracts/CoverageIssue.java) identifies affected intervals. |
| [Flink](classes-flink.md) | [Coverage](../../signal-flink/src/main/java/io/bankstream/flink/Coverage.java) keys repair records. [CorrectionReplay](../../signal-flink/src/main/java/io/bankstream/flink/CorrectionReplay.java) restates a bounded set. |
| [Oracle](classes-oracle.md) | [ProjectionStore](../../signal-oracle/src/main/java/io/bankstream/oracle/ProjectionStore.java) stages partition slices. [SignalAudit](../../signal-oracle/src/main/java/io/bankstream/oracle/SignalAudit.java) verifies deliveries. [GraphQueue](../../signal-oracle/src/main/java/io/bankstream/oracle/GraphQueue.java) manages leases and staging. |
| [Service](classes-service.md) | [SourceInventory](../../signal-service/src/main/java/io/bankstream/service/SourceInventory.java) binds topic identities. [SignalAuditor](../../signal-service/src/main/java/io/bankstream/service/SignalAuditor.java) reads committed ranges. [InvestigationAccess](../../signal-service/src/main/java/io/bankstream/service/InvestigationAccess.java) enforces lookup grants. |

## Scope and evidence

The system boundary starts at `transactions.raw.v1` and ends at the published signal topics, the feature topic, and the read API. Transaction producers and downstream evaluators are external actors. The service supplies evidence and materialized features for evaluation. This document covers the four backend modules and their Kafka, Flink, Oracle, and operational dependencies. The Transaction Stream Lab frontend, publishers, and dashboard state belong to the separate [demo documentation](../../signal-demo/README.md).

Implementation details point to source and configuration files. Deployment assumptions, load limits, and gaps in test coverage are identified in the physical, process, and scenario views.
