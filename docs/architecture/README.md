# Banking Stream Signals backend architecture

Banking Stream Signals turns transaction lifecycle events into detector observations, graph findings, and per-entity feature vectors. It publishes these records through Kafka and exposes Oracle projections through a read-only API. Flink maintains the event-time detector state. A Spring Boot process independently projects Kafka records into Oracle and can run seed-driven graph analysis.

For transaction monitoring teams and sponsors, the [business overview](business-overview.md) explains what the system delivers, how to interpret a finding, and how to verify business fit.

For capacity calculations, failure scenarios, signal reconciliation and proposed production changes, see the [enterprise review](enterprise.md). The [customer model](../../signal-oracle/customer-profile.md) adds SQL-only transaction attribution and current customer views. The [dashboard field guide](../../signal-demo/docs/field-guide.md) follows the corresponding observations through the UI.

The architecture uses Philippe Kruchten's **4+1 view model**. The four views describe responsibilities, runtime behavior, source organization, and deployment. The scenarios show how those views work together under normal processing and failure. This is a description of the current backend implementation. [Kruchten's 4+1 architecture paper](https://arxiv.org/abs/2006.04975)

| View | Question it answers | Primary readers |
| --- | --- | --- |
| [1. Logical view](logical.md) | What does each backend subsystem and class do, and how do the concepts relate? | Engineers, architects, and data consumers |
| [2. Process view](process.md) | How do asynchronous jobs exchange data, hold state, commit results, and recover? | Stream engineers, service engineers, and operators |
| [3. Development view](development.md) | How is code organized, built, tested, and extended? | Maintainers and release engineers |
| [4. Physical view](physical.md) | Where do the jobs, service, broker, and database run, and where does durable state live? | Deployment and platform engineers |
| [+1. Scenarios](scenarios.md) | What can an operator or consumer expect for detection, revision, graph work, API queries, and failures? | Reviewers, integrators, and test engineers |

## Class catalogs

The catalogs cover all 69 named production classes, interfaces, and records in the four backend modules, including named nested types. They give a source link, responsibility, and direct relationships for each type. Anonymous framework adapters are described where they are created. The [development view](development.md#verification-and-test-classes) describes the nine backend test classes.

| Module | Catalog | Types |
| --- | --- | ---: |
| `signal-contracts` | [Wire contracts, validation and topic names](classes-contracts.md) | 7 |
| `signal-flink` | [Flink jobs, detector providers, operators and state](classes-flink.md) | 37 |
| `signal-oracle` | [Oracle store, graph analysis, state and extensions](classes-oracle.md) | 14 |
| `signal-service` | [Spring configuration, consumers, graph worker and API](classes-service.md) | 11 |

## Scope and evidence

The system boundary starts at `transactions.raw.v1` and ends at the published signal topics, the feature topic, and the read API. Transaction producers and downstream evaluators are external actors. The service supplies evidence and materialized features for evaluation. This document covers the four backend modules and their Kafka, Flink, Oracle, and operational dependencies. The Transaction Stream Lab frontend, publishers, and dashboard state belong to the separate [demo documentation](../../signal-demo/README.md).

Implementation details point to source and configuration files. Deployment assumptions, load limits, and gaps in test coverage are identified in the physical, process, and scenario views.
