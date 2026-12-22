"use strict";

const byId = (id) => document.getElementById(id);
const tabs = [...document.querySelectorAll("[data-stage]")];
const sourceTabs = [...document.querySelectorAll("[data-source]")];
const dialog = byId("evidence-dialog");
const activeStates = new Set(["STARTING", "PUBLISHING", "OBSERVING", "CANCELLING", "STOPPING"]);
const stateLabels = {
  READY: "Ready", STARTING: "Connecting", PUBLISHING: "Publishing", OBSERVING: "Collecting evidence",
  VERIFYING: "Confirming storage", COMPLETE: "Run complete", INCOMPLETE: "Observation ended", FAILED: "Run failed",
  CANCELLED: "Stopped", CANCELLING: "Stopping", STOPPING: "Stopping"
};
const topics = {
  decisions: "transactions.decisions.v1", repairs: "signals.repair.v1",
  canonical: "transactions.canonical.v1", edges: "graph.edges.v1", online: "signals.online.v1",
  graph: "signals.graph.v1", features: "signals.features.v1", rejected: "transactions.rejected.v1"
};
const presetValues = {
  baseline: {count: 1000, rate: 1000, distribution: "UNIFORM", mode: "KEYED", accounts: 100},
  "hot-keys": {count: 10000, rate: 3000, distribution: "HOTSPOT", mode: "SKEWED", accounts: 1000},
  "high-load": {count: 100000, rate: 0, distribution: "ZIPF", mode: "EVEN", accounts: 2000}
};
const stageDescriptions = {
  Coverage: "Trace each input through Flink and see which time intervals need review.",
  Flink: "Inspect the patterns and features emitted by the online detectors.",
  Pipeline: "Trace records through publication, canonicalization, graph updates, and materialized features.",
  Oracle: "Inspect the Oracle graph computations started by observed seed signals."
};
const explanations = {
  DECISIONS: "Accepted revisions update the canonical stream. Only the first eligible posting enters first-post detectors. Duplicate means an identical retry, conflict means changed data at the same revision, and stale means an older revision. Late revisions still update the graph. Invalid records have no usable transaction.",
  REPAIRS: "A correction can change graph edges while earlier detector evidence stays in history. A conflict flags two different versions at the same revision. Late data, missing predecessors and detector limits can also leave gaps. Use the affected key, reference and UTC interval to investigate.",
  RAW_INPUT: "Kafka acknowledgements count user transactions accepted by the broker. The partition counts show where those transactions were routed.",
  REJECTIONS: "When a transaction is too late for online processing or malformed, the pipeline can publish a rejection with a reason and the Kafka source position.",
  CANONICAL: "A canonical record is an accepted transaction revision. Identical retries may be removed, and invalid or late records can appear on the rejection topic.",
  EDGE_CDC: "A graph edge records a transfer or a relationship such as a shared device. An inactive revision deactivates the earlier edge with the same ID.",
  ORACLE_GRAPH: "Each edge in the sample was obtained from Oracle. This is the queried account neighborhood and can be limited by coverage and query bounds.",
  ORACLE_SIGNAL: "The Oracle-backed API returned a signal also observed in Kafka. Compare its ID and revision to verify the persisted result.",
  FEATURE_VECTOR: "The vector collects the latest available feature observations for a subject. Each entry keeps its detector identity and scope.",
  VELOCITY: "Counts posted transactions and sums amounts in the configured time pane for a subject and currency. High velocity shows concentrated activity.",
  FAN_IN: "Many distinct senders paid the same recipient within one window. Use the count to understand source diversity and open the evidence to inspect the senders.",
  FAN_OUT: "A single account paid several distinct recipients in one window. Inspect the recipient count and its supporting activity.",
  SHARED_IDENTIFIER: "Several subjects used the same identifier, such as a device. Shared infrastructure can also be legitimate.",
  NEIGHBORHOOD_SKETCH: "Estimates distinct immediate neighbors with bounded memory. Treat the estimate as an approximate count.",
  TWO_HOP_SKETCH: "Estimates counterparties reachable through two matching relay legs. Counts apply to the observed event-time pane.",
  BOUNDED_ADJACENCY: "Shows local transfer-neighborhood activity, such as the number of retained neighbors. Sample and state limits can affect coverage.",
  TIME_BUCKETED_UNION_FIND: "Tracks connected accounts within a time bucket. Read the scope to see which shard and window the component represents.",
  TEMPORAL_CEP: "Matches a declined transfer followed by a posted transfer under the transaction-pattern rules. Check the evidence IDs and timing.",
  RAPID_RELAY: "A middle account received and then passed on funds in a short interval. Timing and amount similarity describe the candidate pattern.",
  CIRCULAR_TRANSFER_3: "Three matching transfer legs return to the first account. The evidence identifies the legs and their ordering.",
  GRAPH_TAINT: "Estimates how strongly a seed's signal could propagate through observed links. Compare the score as a relative propagation strength.",
  GRAPH_TAINT_TARGET: "A target received a propagation score from a seed over the retained graph. The score can decay along the route.",
  GRAPH_LANDMARK_DISTANCE: "Measures how many links connect the seed to reachable targets in the sampled graph. Shorter paths indicate greater topological proximity.",
  GRAPH_LANDMARK_TARGET: "Reports a target's distance from the seed in graph hops. A bounded neighborhood can omit additional paths.",
  GRAPH_PERSONALIZED_PAGERANK: "Ranks the retained graph around the seed. Compare scores within the same result and inspect convergence metrics.",
  GRAPH_PAGERANK_TARGET: "A target's local importance was estimated relative to the seed. A high score is relative to the retained sample.",
  GRAPH_TEMPORAL_LABEL: "Groups nodes with similar weighted connectivity within the observed graph snapshot. Groups can shift as the stream changes.",
  GRAPH_EMBEDDING: "A vector summarizes a subject's local graph structure. Compare the whole vector with another subject to assess structural similarity.",
  ORACLE_ANN: "Cosine distance compares a subject's graph vector with a stored neighbor. A smaller distance means closer vector similarity. Oracle can use exact search without a vector index."
};
const labels = new Intl.NumberFormat(undefined, {maximumFractionDigits: 4});
let view;
let system;
let stage = "Overview";
let selected;
let requestPending = false;
let requestVersion = 0;
let checkKey;
let detailKey;
let inputKey;
let jobKey;
let selectedJob;
let dialogOpener;
let lastRate = {runId: null, at: 0, count: 0, value: 0, state: null};

function setText(element, value) {
  const text = String(value ?? "");
  if (element.textContent !== text) element.textContent = text;
}

function showMessage(message, error = false) {
  const output = byId("source-message");
  output.hidden = !message;
  output.dataset.state = error ? "error" : "success";
  setText(output, message);
}

function format(value) {
  return labels.format(value ?? 0);
}

function metricTiles(values) {
  return Object.entries(values).slice(0, 10).map(([field, value]) => {
    const tile = document.createElement("div");
    tile.className = "metric";
    const number = document.createElement("b");
    number.textContent = typeof value === "number" ? format(value) : value;
    const name = document.createElement("span");
    name.textContent = field.replace(/([a-z])([A-Z])/g, "$1 $2").replace(/_/g, " ");
    tile.append(number, name);
    return tile;
  });
}

function evidenceFor(id) {
  const signal = view.signals?.[id];
  if (signal) {
    const note = [signal.subjectId, signal.scope, signal.truncated ? "bounded evidence" : null].filter(Boolean).join(" · ");
    return {note, metrics: signal.features, payload: signal};
  }
  switch (id) {
    case "DECISIONS":
      return {note: "Sample of up to 40 decisions in arrival order. The position identifies the raw Kafka input.",
        metrics: view.coverage.outcomes, payload: view.coverage.decisions};
    case "REPAIRS":
      return {note: "Up to 40 coverage issues from this run. Totals include all matching notices.",
        metrics: view.coverage.reasons, payload: view.coverage.issues};
    case "RAW_INPUT":
      return {note: "Producer delivery totals for this run.", metrics: {
        acknowledged: view.published, bytes: view.metrics?.publishedBytes ?? 0
      }, payload: {acknowledged: view.published, partitionCounts: view.metrics?.partitions ?? {}}};
    case "REJECTIONS":
      return {note: "A sample of records rejected during this run.", metrics: {rejected: outputs(topics.rejected)},
        payload: view.rejections ?? []};
    case "CANONICAL":
      return {note: "Compare acknowledged input with accepted revisions attributed to this run.",
        metrics: {published: view.published, canonical: view.canonical, rejected: outputs(topics.rejected)},
        payload: {published: view.published, canonical: view.canonical, rejected: outputs(topics.rejected)}};
    case "EDGE_CDC":
      return {note: "A sampled set of edge revisions from the graph change stream.",
        metrics: {observed_edges: outputs(topics.edges), sampled_edges: view.edgeChanges.length}, payload: view.edgeChanges};
    case "ORACLE_GRAPH":
      return {note: "Oracle returned this neighborhood sample.",
        metrics: {returned_edges: view.oracleEdges.length}, payload: view.oracleEdges};
    case "ORACLE_SIGNAL":
      return {note: "The Oracle-backed API returned this signal.",
        metrics: view.oracleSignal?.features ?? {}, payload: view.oracleSignal};
    case "FEATURE_VECTOR":
      return {note: "Kafka returned a materialized vector for " + view.vector?.subjectId + ".",
        metrics: {scoped_features: Object.keys(view.vector?.signals ?? {}).length}, payload: view.vector};
    default:
      return null;
  }
}

function observationChecks() {
  return [...view.checks,
    {id: "RAW_INPUT", stage: "Pipeline", label: "Kafka producer acknowledgements", observed: view.published > 0},
    {id: "REJECTIONS", stage: "Pipeline", label: "Rejected or late records", observed: outputs(topics.rejected) > 0}];
}

function renderDetailTable(columns, rows) {
  const container = byId("detail-rows");
  container.hidden = !rows.length;
  if (!rows.length) {
    container.replaceChildren();
    return;
  }
  const table = document.createElement("table");
  const header = table.createTHead().insertRow();
  for (const column of columns) {
    const cell = document.createElement("th");
    cell.scope = "col";
    cell.textContent = column;
    header.append(cell);
  }
  const body = table.createTBody();
  for (const values of rows) {
    const row = body.insertRow();
    for (const value of values) row.insertCell().textContent = typeof value === "number" ? format(value) : value ?? "—";
  }
  container.replaceChildren(table);
}

function renderDetail() {
  if (selectedJob || !view) return;
  const check = observationChecks().find(({id}) => id === selected);
  if (!check) return;
  const hasSample = (check.id === "DECISIONS" && view.coverage.decisions.length)
    || (check.id === "REPAIRS" && view.coverage.issues.length);
  const evidence = check.observed || hasSample ? evidenceFor(check.id) : null;
  const key = JSON.stringify([view.runId, view.state, check, evidence]);
  if (key === detailKey) return;
  detailKey = key;
  setText(byId("detail-stage"), check.stage === "Oracle" ? "Oracle graph" : check.stage);
  setText(byId("detail-title"), check.label);
  setText(byId("detail-state"), evidence?.note ?? (view.state === "VERIFYING" && check.id === "ORACLE_SIGNAL"
    ? view.message : activeStates.has(view.state) ?
    "Waiting for a record from this run." : "This observation has no matching evidence from the current run."));
  const meaning = explanations[check.id];
  setText(byId("detail-explanation"), meaning);
  byId("detail-explanation").hidden = !meaning;
  byId("detail-metrics").replaceChildren(...metricTiles(evidence?.metrics ?? {}));
  if (check.id === "EDGE_CDC" || check.id === "ORACLE_GRAPH") {
    renderDetailTable(["From", "To", "Relationship", "State"], (evidence?.payload ?? []).map((edge) =>
      [edge.sourceId, edge.targetId, edge.relationship, edge.active ? "Active" : "Inactive"]));
  } else if (check.id === "DECISIONS") {
    renderDetailTable(["Transaction", "Rev", "Status", "Minor units", "Outcome", "First post", "Position"],
      view.coverage.decisions.map(({transaction: tx, outcome, firstPosted, position}) =>
        [tx?.transactionId, tx?.revision, tx?.status, tx?.amountMinor, outcome, firstPosted ? "Yes" : "No", position]));
  } else if (check.id === "REPAIRS") {
    renderDetailTable(["Reason", "Affected key", "From (UTC)", "Through (UTC)", "Reference"],
      view.coverage.issues.map((issue) => [issue.reason, issue.affectedKey,
        new Date(issue.fromMs).toISOString(), new Date(issue.throughMs).toISOString(), issue.reference]));
  } else if (check.id === "REJECTIONS") {
    renderDetailTable(["Kafka source position", "Reason"], (view.rejections ?? []).map((entry) => [entry.position, entry.reason]));
  } else {
    renderDetailTable([], []);
  }
  byId("payload-wrap").hidden = evidence?.payload == null;
  setText(byId("payload"), evidence?.payload == null ? "" : JSON.stringify(evidence.payload, null, 2));
}

function openEvidence(id) {
  if (!dialog.open) dialogOpener = {check: id};
  if (selectedJob) detailKey = null;
  selectedJob = null;
  if (id !== selected) byId("payload-wrap").open = false;
  selected = id;
  renderDetail();
  if (!dialog.open) dialog.showModal();
}

async function openJob(job) {
  const selection = {};
  if (!dialog.open) dialogOpener = {job: job.id};
  selectedJob = selection;
  byId("payload-wrap").hidden = true;
  byId("payload-wrap").open = false;
  byId("detail-metrics").replaceChildren();
  renderDetailTable([], []);
  setText(byId("detail-stage"), "Flink execution");
  setText(byId("detail-title"), job.name);
  setText(byId("detail-explanation"), "These counters are cumulative for the running Flink job. Compare reads, writes, and parallelism across operators. Backpressure time measures time an operator spent waiting for downstream capacity.");
  byId("detail-explanation").hidden = false;
  setText(byId("detail-state"), "Loading operator metrics…");
  if (!dialog.open) dialog.showModal();
  try {
    const response = await fetch("/api/demo/flink?job=" + encodeURIComponent(job.id), {cache: "no-store"});
    if (!response.ok) throw new Error("Flink operator metrics are unavailable");
    const result = await response.json();
    if (selectedJob !== selection) return;
    const operators = result.operators ?? [];
    setText(byId("detail-state"), result.state ?? job.state);
    renderDetailTable(["Operator", "State", "Parallelism", "Read", "Written", "Backpressure ms"],
      operators.map((operator) => [operator.name, operator.state, operator.parallelism, operator.readRecords,
        operator.writeRecords, operator.backpressuredMillis]));
    setText(byId("payload"), JSON.stringify(result, null, 2));
    byId("payload-wrap").hidden = false;
  } catch {
    if (selectedJob === selection) setText(byId("detail-state"), "Flink operator metrics are unavailable. Open Flink jobs to check the cluster directly.");
  }
}

function renderJobs() {
  const jobs = (system?.flink?.jobs ?? []).filter(({id}) => typeof id === "string" && /^[0-9a-f]{32}$/i.test(id));
  const container = byId("flink-jobs");
  container.hidden = stage !== "Flink" || !jobs.length;
  if (container.hidden) return;
  const key = JSON.stringify(jobs);
  if (key === jobKey) return;
  jobKey = key;
  const title = document.createElement("h3");
  title.textContent = "Execution jobs";
  const buttons = jobs.map((job) => {
    const button = document.createElement("button");
    button.className = "check";
    button.type = "button";
    button.dataset.job = job.id;
    const name = document.createElement("span");
    name.textContent = job.name;
    const status = document.createElement("span");
    status.className = "check-icon" + (job.state === "RUNNING" ? " pass" : "");
    status.textContent = job.state;
    button.append(name, status);
    button.addEventListener("click", () => openJob(job));
    return button;
  });
  container.replaceChildren(title, ...buttons);
}

function outputs(topic) {
  return view?.metrics?.outputs?.[topic] ?? 0;
}

function checkStatus(check) {
  if (check.observed) return "Observed";
  if (check.id === "ORACLE_SIGNAL" && view.state === "VERIFYING") return "Confirming storage";
  if (view.state === "READY") return "Ready";
  if (check.stage === "Oracle") {
    if (!activeStates.has(view.state)) {
      if (!view.graphSeed && !outputs(topics.graph)) return "No seed";
      return view.state === "INCOMPLETE" ? "Not captured" : "No match";
    }
    if (!view.graphSeed && !outputs(topics.graph)) return "Awaiting seed";
    if (!view.oracleSeed && !outputs(topics.graph)) return "Awaiting storage";
    return "Awaiting result";
  }
  if (activeStates.has(view.state)) return "Pending";
  return view.metrics?.mode === "GUIDED" && view.state === "INCOMPLETE" ? "Missing" : "No match";
}

function graphProgress() {
  const active = activeStates.has(view.state);
  const metrics = system?.metrics ?? {};
  const seed = view.graphSeed;
  const markers = view.metrics?.observedClocks + " / " + view.metrics?.expectedClocks;
  if (view.state === "READY") return ["Ready for a graph example", "Run the example above or the full guided scenario. Each row opens an explanation and fills with live results."];
  if (view.state === "FAILED") return ["Run failed", view.message];
  if (outputs(topics.graph)) return ["Graph signals received", view.oracleSignal
    ? "Oracle confirmed a published result. Open a row below to inspect the subject, scope and signal features."
    : "Kafka has graph output. The dashboard has yet to confirm a matching result through the Oracle API."
      + (metrics.graph_lag > 0 ? " Graph result projection lag · " + format(metrics.graph_lag) + " offsets." : "")];
  if (!outputs(topics.decisions) && !view.canonical) return [active ? "Waiting for Flink" : "No Flink output captured",
    "Kafka acknowledged " + format(view.published) + " inputs. Check the transaction job and completed checkpoints in Flink."];
  if (!seed) return [active ? "Looking for fan-in or a rapid relay" : "No graph seed captured",
    "Closing markers · " + markers + ". Only active FAN_IN or RAPID_RELAY signals start the demo graph worker. The five-input revision example produces neither."];
  const subject = seed.algorithm + " · " + seed.subjectId;
  if (!system?.oracle?.reachable) return ["Oracle readiness unconfirmed", subject + ". Check signal-service readiness and the Oracle connection."];
  if (!view.oracleSeed || !view.oracleEdges.length) {
    const stalled = (metrics.online_retries > 0 && metrics.online_written === 0)
      || (metrics.edges_retries > 0 && metrics.edges_written === 0);
    return [stalled ? "Oracle writes are retrying" : active ? "Checking Oracle storage" : "Oracle storage unconfirmed",
      subject + ". " + (view.oracleSeed ? "Seed stored. " : "Seed lookup unconfirmed. ")
      + (view.oracleEdges.length ? "Neighborhood returned. " : "No neighborhood returned. ")
      + (stalled ? "Inspect projection retries in the signal-service logs." : "Check the edge and online signal counters below.")];
  }
  if (active && metrics.edges_lag > 0 && metrics.bank_signals_graph_barrier_waits_total > 0) {
    return ["Oracle is catching up on graph edges", subject + ". The slowest edge worker reports a lag of "
      + format(metrics.edges_lag) + " offsets. The graph worker checks edge progress before analyzing a seed."];
  }
  return [active ? "Waiting for graph analysis" : "Graph output unconfirmed",
    subject + ". The seed and neighborhood reached Oracle. Check barrier waits, graph retries and results published below."];
}

function renderGraphProgress() {
  byId("graph-example").hidden = stage !== "Oracle";
  if (stage !== "Oracle" || !view) return;
  const [title, hint] = graphProgress();
  setText(byId("graph-state"), title);
  setText(byId("graph-hint"), hint + (view.state === "INCOMPLETE"
    ? " Capture ended. Start a new example after the pipeline recovers to see fresh results." : ""));
}

function renderMonitor() {
  renderGraphProgress();
  const panel = byId("service-monitor");
  const audit = stage === "Coverage";
  panel.hidden = !audit && stage !== "Oracle";
  if (panel.hidden) return;
  const metrics = system?.metrics ?? {};
  const scan = metrics.bank_signals_audit_scan_epoch;
  const values = audit ? {
    unverified_offsets: metrics.bank_signals_audit_offsets_remaining,
    open_issues: metrics.bank_signals_repair_open
  } : {
    edges_written: metrics.edges_written, edge_retries: metrics.edges_retries,
    online_written: metrics.online_written, online_retries: metrics.online_retries,
    edge_lag: metrics.edges_lag, online_lag: metrics.online_lag,
    barrier_waits: metrics.bank_signals_graph_barrier_waits_total,
    graph_retries: metrics.bank_signals_graph_retries_total,
    seeds_staged: metrics.bank_signals_graph_seeds_staged_total,
    results_published: metrics.bank_signals_graph_outbox_published_total
  };
  const queued = (count) => count == null ? "—" : format(count);
  const backlog = "Pending in Oracle · Fan-in " + queued(metrics.fan_in_pending)
    + " · Rapid relay " + queued(metrics.rapid_relay_pending);
  const status = byId("monitor-status");
  byId("graph-delivery").hidden = audit;
  setText(byId("graph-delivery"), "Graph result storage · " + queued(metrics.graph_written) + " written · "
    + queued(metrics.graph_retries) + " retries · " + queued(metrics.graph_lag) + " offsets behind");
  const missing = Object.values(values).every(value => value == null);
  const stale = scan > 0 && Date.now() / 1000 - scan > 180;
  setText(byId("monitor-title"), audit ? "Independent Oracle audit" : "Graph worker");
  status.dataset.warning = String(missing || (audit && (!scan || stale)));
  setText(status, missing ? "Service metrics unavailable. Check signal-service and its metrics endpoint."
    : !audit ? backlog
    : !scan ? "Waiting for the first audit scan."
    : (stale ? "Scan overdue · " : "Last scan · ") + new Date(scan * 1000).toLocaleString());
  byId("monitor-values").replaceChildren(...metricTiles(Object.fromEntries(
    Object.entries(values).map(([name, value]) => [name, value ?? "—"]))));
  setText(byId("monitor-guide"), audit
    ? "The audit compares committed Kafka inputs and signals with Oracle receipts. Offsets can fall to zero while earlier issues remain open. A dash means the measurement is unavailable."
    : "Pending counts include older runs. The worker takes requests from each queue separately. Lag is the largest reported offset gap. Other counters cover the service lifetime. A dash means no reading is available.");
}

function renderStage() {
  const overview = stage === "Overview";
  byId("panel-Overview").hidden = !overview;
  byId("panel-observations").hidden = overview;
  tabs.forEach((tab) => tab.setAttribute("aria-pressed", String(tab.dataset.stage === stage)));
  renderJobs();
  renderMonitor();
  if (!view || overview) return;
  setText(byId("stage-title"), stage === "Coverage" ? "Decisions and coverage" : stage === "Oracle" ? "Oracle graph observations" : stage + " observations");
  setText(byId("stage-description"), stageDescriptions[stage]);
  document.querySelectorAll("[data-explanation]").forEach((panel) => { panel.hidden = panel.dataset.explanation !== stage; });
  const checks = observationChecks().filter((check) => check.stage === stage);
  const stageCounters = {
    Coverage: {published: view.published, decisions: outputs(topics.decisions),
      first_posts: view.coverage.firstPosts, coverage_issues: outputs(topics.repairs)},
    Flink: {online_signals: outputs(topics.online), canonical_revisions: view.canonical,
      watermark_markers: (view.metrics?.observedClocks ?? 0) + " / " + (view.metrics?.expectedClocks ?? 0)},
    Pipeline: {published: view.published, canonical: view.canonical, rejected: outputs(topics.rejected),
      edge_changes: outputs(topics.edges), feature_vectors: outputs(topics.features)},
    Oracle: {fan_in: view.metrics?.algorithms?.FAN_IN ?? 0, rapid_relays: view.metrics?.algorithms?.RAPID_RELAY ?? 0,
      sampled_edges: view.oracleEdges.length, graph_signals: outputs(topics.graph)}
  }[stage];
  const key = JSON.stringify([stage, view.state, !!view.graphSeed, !!view.oracleSeed, checks, stageCounters, view.metrics?.algorithms, view.coverage.outcomes]);
  if (key === checkKey) return;
  checkKey = key;
  byId("revision-example").hidden = stage !== "Coverage";
  const mix = byId("decision-mix");
  mix.hidden = stage !== "Coverage" || !outputs(topics.decisions);
  if (!mix.hidden) {
    mix.replaceChildren(...Object.entries(view.coverage.outcomes).sort().map(([outcome, count]) => {
      const badge = document.createElement("span");
      badge.dataset.outcome = outcome;
      badge.textContent = outcome + " · " + format(count);
      return badge;
    }));
  }
  byId("stage-details").replaceChildren(...metricTiles(stageCounters));
  const focused = document.activeElement?.dataset.check;
  const rows = checks.map((check) => {
    const row = document.createElement("li");
    const button = document.createElement("button");
    button.type = "button";
    button.className = "check";
    button.dataset.check = check.id;
    const label = document.createElement("span");
    label.textContent = check.label;
    const status = document.createElement("span");
    status.className = "check-icon" + (check.observed ? " pass" : "");
    const algorithm = view.signals?.[check.id]?.algorithm ?? check.id;
    const observed = check.observed ? view.metrics?.algorithms?.[algorithm] : null;
    status.textContent = observed ? "Observed · " + format(observed) : checkStatus(check);
    button.append(label, status);
    button.addEventListener("click", () => openEvidence(check.id));
    row.append(button);
    return row;
  });
  byId("checks").replaceChildren(...rows);
  if (focused && !dialog.open) rows.find((row) => row.firstChild.dataset.check === focused)?.firstChild.focus();
}

function renderOverview() {
  if (!view) return;
  const received = view.published;
  const onlineCount = outputs(topics.online);
  const graphCount = outputs(topics.graph);
  setText(byId("stage-kafka"), received ? format(received) + " acknowledged" : "Ready for events");
  setText(byId("stage-coverage"), outputs(topics.decisions) || outputs(topics.repairs)
    ? format(outputs(topics.decisions)) + " decisions · " + format(outputs(topics.repairs)) + " issues"
    : "Waiting for decisions");
  setText(byId("stage-flink"), onlineCount ? format(onlineCount) + " online signals" : "Waiting for evidence");
  setText(byId("stage-oracle"), graphCount ? format(graphCount) + " graph signals" : graphProgress()[0]);
  const counts = view.metrics?.partitions ?? {};
  const known = Array.isArray(system?.partitions) ? system.partitions.map(String) : [];
  const partitions = [...new Set([...known, ...Object.keys(counts)])].sort((a, b) => Number(a) - Number(b));
  setText(byId("partition-total"), partitions.length);
  if (partitions.length) {
    const max = Math.max(1, ...Object.values(counts));
    const rows = partitions.map((id) => {
      const count = counts[id] ?? 0;
      const row = document.createElement("div");
      row.className = "partition-row";
      const label = document.createElement("span");
      label.textContent = "Partition " + id;
      const meter = document.createElement("meter");
      meter.max = max;
      meter.value = count;
      meter.setAttribute("aria-label", "Partition " + id + " acknowledged records");
      const total = document.createElement("strong");
      total.textContent = format(count);
      row.append(label, meter, total);
      return row;
    });
    byId("partition-activity").replaceChildren(...rows);
  }
  const observed = view.checks.filter((check) => check.observed && ["Flink", "Oracle"].includes(check.stage));
  const overview = byId("overview-signals");
  const observations = JSON.stringify(observed);
  if (overview.dataset.observations === observations) return;
  overview.dataset.observations = observations;
  const focused = document.activeElement?.dataset.check;
  if (observed.length) {
    const buttons = observed.map((check) => {
      const button = document.createElement("button");
      button.type = "button";
      button.dataset.check = check.id;
      button.textContent = check.label;
      button.addEventListener("click", () => openEvidence(check.id));
      return button;
    });
    overview.replaceChildren(...buttons);
    if (focused && !dialog.open) buttons.find((button) => button.dataset.check === focused)?.focus();
  } else {
    const empty = document.createElement("p");
    empty.className = "empty";
    empty.textContent = view.state === "COMPLETE" ? "No detector matched this stream." : "Detector evidence appears here as it arrives.";
    overview.replaceChildren(empty);
  }
}

function renderInput() {
  const key = JSON.stringify([view.runId, view.transactions]);
  if (key === inputKey) return;
  inputKey = key;
  const length = view.transactions.length;
  const planned = view.metrics?.planned ?? 0;
  setText(byId("transaction-count"), length ? (planned > length ? format(length) + " of " + format(planned) : format(length)) : "");
  const currencyFormats = new Map();
  const short = (token) => token?.replace(view.runId + "~", "") ?? "";
  const rows = view.transactions.map((event) => {
    if (!currencyFormats.has(event.currency)) currencyFormats.set(event.currency,
      new Intl.NumberFormat(undefined, {style: "currency", currency: event.currency}));
    const amount = currencyFormats.get(event.currency);
    const units = 10 ** amount.resolvedOptions().maximumFractionDigits;
    const values = [short(event.transactionId), event.revision, short(event.senderId), short(event.receiverId),
      amount.format(event.amountMinor / units), event.status, new Date(event.eventTime).toISOString()];
    const row = document.createElement("tr");
    for (const value of values) {
      const cell = document.createElement("td");
      cell.textContent = value;
      row.append(cell);
    }
    return row;
  });
  byId("transactions").replaceChildren(...rows);
}

function updateRunControls() {
  const active = activeStates.has(view?.state);
  for (const id of ["run", "run-graph", "run-revisions", "generate", "send-transaction", "upload-jsonl"]) byId(id).disabled = requestPending || active;
  byId("stop").hidden = !active;
  byId("stop").disabled = requestPending || view?.state === "STOPPING" || view?.state === "CANCELLING";
}

function render(result) {
  view = result;
  updateRunControls();
  const now = performance.now();
  if (lastRate.runId !== view.runId) lastRate = {runId: view.runId, at: now, count: 0, value: 0, state: null};
  if (view.published > lastRate.count && now > lastRate.at) {
    lastRate.value = Math.round((view.published - lastRate.count) * 1000 / (now - lastRate.at));
  } else if (view.state === "PUBLISHING" && lastRate.state === "PUBLISHING") {
    lastRate.value = 0;
  }
  lastRate = {...lastRate, at: now, count: view.published, state: view.state};
  const observed = view.checks.filter((check) => check.observed).length;
  const guided = view.metrics?.mode === "GUIDED";
  setText(byId("status"), stateLabels[view.state] ?? view.state);
  setText(byId("status-detail"), view.state === "INCOMPLETE" && view.graphSeed && !outputs(topics.graph)
    ? "Flink found graph seeds, but capture ended before graph results arrived. Open Oracle graph for details." : view.message);
  setText(byId("published"), format(view.published));
  setText(byId("canonical"), format(view.canonical));
  setText(byId("count"), guided ? observed + " / " + view.checks.length : observed);
  const publicationMillis = view.metrics?.publishElapsedMillis ?? 0;
  const rate = publicationMillis > 0 ? Math.round(view.published * 1000 / publicationMillis) : lastRate.value;
  setText(byId("rate"), format(rate));
  const planned = view.metrics?.planned ?? 0;
  const progress = byId("run-progress");
  progress.hidden = !view.runId;
  progress.value = guided ? 100 * observed / Math.max(1, view.checks.length) :
    (planned ? 100 * Math.min(1, view.published / planned) : 0);
  progress.setAttribute("aria-label", guided ? "Guided observation progress" : "Transaction publication progress");
  setText(byId("run-id"), view.runId ? view.runId + (view.asOf ? " · " + new Date(view.asOf).toISOString() : "") : "");
  renderOverview();
  renderStage();
  renderInput();
  if (dialog.open) renderDetail();
}

async function refresh() {
  try {
    const version = requestVersion;
    if (!requestPending) {
      const response = await fetch("/api/demo/run", {cache: "no-store"});
      if (!response.ok) throw new Error("Status request failed");
      const snapshot = await response.json();
      if (version === requestVersion && !requestPending) render(snapshot);
    }
  } catch {
    setText(byId("status-detail"), "The demo server is unavailable. Reconnecting…");
  } finally {
    setTimeout(refresh, 1000);
  }
}

async function refreshSystem() {
  try {
    const response = await fetch("/api/demo/system", {cache: "no-store"});
    if (!response.ok) throw new Error("Service status unavailable");
    system = await response.json();
    const jobs = system.flink?.jobs ?? [];
    setText(byId("system-flink"), system.flink?.reachable ?
      (jobs.length ? jobs.map((job) => job.name + " · " + job.state).join(" / ") : "Flink reachable · no jobs returned") : "Flink unavailable");
    const readiness = {UP: "Signal service and Oracle ready", DOWN: "Signal service not ready · check Oracle and service logs",
      UNREACHABLE: "Signal service unreachable · Oracle status unknown"};
    setText(byId("system-oracle"), readiness[system.oracle?.readiness] ?? "Oracle readiness unknown");
    byId("system-flink").dataset.connected = Boolean(system.flink?.reachable);
    byId("system-oracle").dataset.connected = Boolean(system.oracle?.reachable);
    renderOverview();
    renderJobs();
    renderMonitor();
  } catch {
    system = null;
    renderMonitor();
    setText(byId("system-flink"), "Flink status unavailable");
    setText(byId("system-oracle"), "Oracle status unavailable");
    byId("system-flink").dataset.connected = false;
    byId("system-oracle").dataset.connected = false;
  } finally {
    setTimeout(refreshSystem, 5000);
  }
}

async function send(path, method, contentType, body) {
  if (requestPending) return;
  requestPending = true;
  requestVersion++;
  updateRunControls();
  showMessage(method === "DELETE" ? "Stopping the run…" : "Preparing the transaction input…");
  try {
    const response = await fetch(path, {method, headers: contentType ? {"Content-Type": contentType} : {}, body});
    const result = await response.json().catch(() => null);
    if (result?.checks) render(result);
    if (response.status === 409) {
      showMessage("A run is already active. Wait for it to finish or stop it first.", true);
    } else if (!response.ok) {
      showMessage(result?.error ?? result?.message ?? "The request could not be completed.", true);
    } else {
      showMessage(method === "DELETE" ? "Stop requested. Acknowledged transactions remain in Kafka." : "Input accepted. Follow the run in Observations.");
    }
  } catch {
    showMessage("Could not reach the demo server. Check that the service is running.", true);
  } finally {
    requestPending = false;
    updateRunControls();
  }
}

function selectStage(name) {
  stage = name;
  renderStage();
}

tabs.forEach((tab) => tab.addEventListener("click", () => selectStage(tab.dataset.stage)));
dialog.addEventListener("close", () => {
  if (dialog.open) return;
  if (dialogOpener) {
    const buttons = [...document.querySelectorAll("button[data-check], button[data-job]")];
    buttons.find((button) => !button.closest("[hidden]") &&
      ((dialogOpener.check && button.dataset.check === dialogOpener.check) ||
       (dialogOpener.job && button.dataset.job === dialogOpener.job)))?.focus();
  }
  dialogOpener = null;
  selectedJob = null;
  detailKey = null;
});
document.querySelectorAll("[data-open-stage]").forEach((button) => {
  button.addEventListener("click", () => selectStage(button.dataset.openStage));
});
sourceTabs.forEach((button) => button.addEventListener("click", () => {
  sourceTabs.forEach((item) => {
    const selected = item === button;
    item.setAttribute("aria-pressed", String(selected));
    byId("source-" + item.dataset.source).hidden = !selected;
  });
  showMessage("");
}));

function syncPartitionMode() {
  byId("generator-partition").disabled = byId("generator-partition-mode").value !== "PINNED";
}
byId("generator-partition-mode").addEventListener("change", syncPartitionMode);
document.querySelectorAll("[data-preset]").forEach((button) => {
  button.addEventListener("click", () => {
    const values = presetValues[button.dataset.preset];
    for (const [field, value] of Object.entries(values)) byId("generator-" + (field === "mode" ? "partition-mode" : field)).value = value;
    syncPartitionMode();
  });
});

byId("run").addEventListener("click", () => send("/api/demo/run", "POST", "application/json", "{}"));
byId("run-graph").addEventListener("click", () => send("/api/demo/graph", "POST", "application/json", "{}"));
byId("run-revisions").addEventListener("click", async () => {
  try {
    const example = await fetch("/revisions.jsonl");
    if (!example.ok) throw new Error();
    await send("/api/demo/jsonl?replay=true", "POST", "application/x-ndjson", await example.text());
  } catch {
    showMessage("The revision example could not be loaded.", true);
  }
});
byId("stop").addEventListener("click", () => send("/api/demo/run", "DELETE"));
byId("source-generator").addEventListener("submit", (event) => {
  event.preventDefault();
  const integer = (field) => Number(byId("generator-" + field).value);
  const partitionStrategy = byId("generator-partition-mode").value;
  const request = {
    count: integer("count"), accounts: integer("accounts"), seed: integer("seed"),
    distribution: byId("generator-distribution").value, ratePerSecond: integer("rate"),
    partitionStrategy, partition: partitionStrategy === "PINNED" ? integer("partition") : null
  };
  send("/api/demo/generate", "POST", "application/json", JSON.stringify(request));
});
byId("transaction-example").addEventListener("click", () => {
  byId("transaction-file").value = "";
  byId("transaction-json").value = JSON.stringify({
    transactionId: "payment-1", revision: 1, eventTime: Date.now(), senderId: "customer-1", receiverId: "merchant-1",
    amountMinor: 4250, currency: "PLN", status: "POSTED", deviceId: "device-1"
  }, null, 2);
});
byId("source-transaction").addEventListener("submit", (event) => {
  event.preventDefault();
  const body = byId("transaction-file").files[0] ?? byId("transaction-json").value.trim();
  if (!body) return showMessage("Choose a JSON file or paste one transaction.", true);
  send("/api/demo/transaction?replay=" + byId("transaction-replay").checked, "POST", "application/json", body);
});
byId("source-jsonl").addEventListener("submit", (event) => {
  event.preventDefault();
  const file = byId("jsonl-file").files[0];
  if (!file) return showMessage("Choose a JSON Lines file.", true);
  send("/api/demo/jsonl?replay=" + byId("jsonl-replay").checked, "POST", "application/x-ndjson", file);
});

const links = new URL(window.location.origin);
links.port = "8081";
byId("flink-link").href = links.toString();
links.port = "8086";
links.pathname = "/actuator/prometheus";
byId("metrics-link").href = links.toString();
refresh();
refreshSystem();
