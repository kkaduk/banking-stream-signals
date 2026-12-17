"use strict";

const byId = (id) => document.getElementById(id);
const running = new Set(["STARTING", "PUBLISHING", "OBSERVING"]);
const stateLabels = {
  READY: "Ready",
  STARTING: "Connecting",
  PUBLISHING: "Publishing",
  OBSERVING: "Collecting evidence",
  COMPLETE: "Demo passed",
  INCOMPLETE: "Checks missing",
  FAILED: "Run failed"
};
const labels = new Intl.NumberFormat(undefined, {maximumFractionDigits: 4});
let view;
let stage = "Flink";
let selected;
let checkKey;
let inputKey;
let detailKey;
let posting = false;

function setText(element, value) {
  if (element.textContent !== value) element.textContent = value;
}

function metrics(values) {
  return Object.entries(values).slice(0, 6).map(([field, value]) => {
    const tile = document.createElement("div");
    tile.className = "metric";
    const count = document.createElement("b");
    count.textContent = typeof value === "number" ? labels.format(value) : value;
    const name = document.createElement("span");
    name.textContent = field.replace(/([a-z])([A-Z])/g, "$1 $2").replace(/_/g, " ");
    tile.append(count, name);
    return tile;
  });
}

function evidenceFor(id) {
  if (view.signals[id]) {
    const signal = view.signals[id];
    const note = [signal.subjectId, signal.scope, signal.truncated ? "bounded evidence" : null].filter(Boolean).join(" · ");
    return {note, metrics: signal.features, payload: signal};
  }
  switch (id) {
    case "CANONICAL":
      return {note: "The duplicate source revision was removed from the canonical stream.", metrics: {
        published: view.published, canonical: view.canonical
      }, payload: {published: view.published, canonical: view.canonical}};
    case "EDGE_CDC":
      return {note: "The reversal produced deactivation records on the graph edge topic.",
        metrics: {deactivated_edges: view.edgeChanges.length}, payload: view.edgeChanges};
    case "ORACLE_GRAPH":
      return {note: "Oracle returned this neighborhood for " + view.subjects["hub-a"] + ".",
        metrics: {returned_edges: view.oracleEdges.length}, payload: view.oracleEdges};
    case "ORACLE_SIGNAL":
      return {note: "Oracle's API returned the same graph signal that was observed in Kafka.",
        metrics: view.oracleSignal.features, payload: view.oracleSignal};
    case "FEATURE_VECTOR":
      return {note: "This Kafka feature vector contains both Flink and Oracle graph evidence.",
        metrics: {scoped_features: Object.keys(view.vector.signals).length}, payload: view.vector};
    default:
      return null;
  }
}

function renderDetail(check) {
  const evidence = check?.observed ? evidenceFor(check.id) : null;
  const key = JSON.stringify([view.runId, check, evidence]);
  if (key === detailKey) return;
  detailKey = key;
  setText(byId("detail-stage"), stage === "Oracle" ? "Oracle graph" : stage);
  setText(byId("detail-title"), check?.label ?? "Detector evidence");
  setText(byId("detail-state"), evidence?.note ?? "Waiting for a record from this run.");
  byId("detail-metrics").replaceChildren(...metrics(evidence?.metrics ?? {}));
  byId("payload-wrap").hidden = !evidence;
  setText(byId("payload"), evidence ? JSON.stringify(evidence.payload, null, 2) : "");
}

function renderChecks() {
  const checks = view.checks.filter((check) => check.stage === stage);
  selected = checks.some(({id}) => id === selected) ? selected : checks[0]?.id;
  const key = JSON.stringify([checks, selected]);
  if (key !== checkKey) {
    checkKey = key;
    const focused = document.activeElement?.dataset.check;
    const rows = checks.map((check) => {
      const row = document.createElement("li");
      const button = document.createElement("button");
      button.type = "button";
      button.className = "check";
      button.dataset.check = check.id;
      if (check.id === selected) button.setAttribute("aria-current", "true");
      const label = document.createElement("span");
      label.textContent = check.label;
      const icon = document.createElement("span");
      icon.className = "check-icon" + (check.observed ? " pass" : "");
      icon.textContent = check.observed ? "Observed" : "Pending";
      button.append(label, icon);
      button.addEventListener("click", () => {
        selected = check.id;
        renderChecks();
      });
      row.append(button);
      return row;
    });
    byId("checks").replaceChildren(...rows);
    if (focused) rows.find((row) => row.firstChild.dataset.check === focused)?.firstChild.focus();
  }
  renderDetail(checks.find(({id}) => id === selected));
}

function renderInput() {
  const key = JSON.stringify([view.runId, view.transactions.length]);
  if (key === inputKey) return;
  inputKey = key;
  setText(byId("transaction-count"), view.transactions.length ? String(view.transactions.length) : "");
  const short = (token) => token?.replace(view.runId + "~", "") ?? "";
  const rows = view.transactions.map((event) => {
    const row = document.createElement("tr");
    const amount = new Intl.NumberFormat(undefined, {style: "currency", currency: event.currency});
    const columns = [
      short(event.transactionId), event.revision, short(event.senderId), short(event.receiverId),
      amount.format(event.amountMinor / 100), event.status, new Date(event.eventTime).toISOString().slice(11, 23) + " UTC"
    ];
    for (const value of columns) {
      const cell = document.createElement("td");
      cell.textContent = value;
      row.append(cell);
    }
    return row;
  });
  byId("transactions").replaceChildren(...rows);
}

function render(result) {
  view = result;
  const active = posting || running.has(view.state);
  const count = view.checks.filter(({observed}) => observed).length;
  byId("run").disabled = active;
  setText(byId("status"), stateLabels[view.state] ?? view.state);
  setText(byId("status-detail"), view.message);
  setText(byId("published"), String(view.published));
  setText(byId("canonical"), String(view.canonical));
  setText(byId("count"), count + " / " + view.checks.length);
  setText(byId("run-id"), view.runId ? view.runId + (view.asOf ? " · " + new Date(view.asOf).toISOString() : "") : "");
  renderChecks();
  renderInput();
}

async function refresh() {
  try {
    if (!posting) {
      const response = await fetch("/api/demo/run", {cache: "no-store"});
      if (!response.ok) throw new Error("Status request failed");
      const result = await response.json();
      if (!posting) render(result);
    }
  } catch {
    setText(byId("status-detail"), "The demo server is unavailable. Reconnecting…");
  } finally {
    setTimeout(refresh, 1000);
  }
}

document.querySelectorAll(".tab").forEach((button) => {
  button.addEventListener("click", () => {
    stage = button.dataset.stage;
    document.querySelectorAll(".tab").forEach((tab) => tab.setAttribute("aria-pressed", String(tab === button)));
    if (view) renderChecks();
  });
});

byId("run").addEventListener("click", async () => {
  posting = true;
  byId("run").disabled = true;
  try {
    const response = await fetch("/api/demo/run", {
      method: "POST", headers: {"Content-Type": "application/json"}, body: "{}"
    });
    if (response.status !== 202 && response.status !== 409) throw new Error("Run request failed");
    posting = false;
    render(await response.json());
  } catch {
    posting = false;
    byId("run").disabled = false;
    setText(byId("status-detail"), "Could not start the scenario. Check the demo server logs.");
  }
});

const linkHost = new URL(window.location.origin);
linkHost.port = "8081";
byId("flink-link").href = linkHost.toString();
linkHost.port = "8086";
linkHost.pathname = "/actuator/prometheus";
byId("metrics-link").href = linkHost.toString();
refresh();
