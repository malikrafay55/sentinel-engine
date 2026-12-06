"use strict";

const $ = id => document.getElementById(id);
const nodes = selector => [...document.querySelectorAll(selector)];
const list = value => Array.isArray(value) ? value : [];
const viewNames = ["desk", "proposals", "markets", "journal", "settings"];
const PAGE = "sentinel.desk.preferences.v1";
const DAY = 86400000;
const STOP_LIQUIDATION_ERROR = "Stop Loss must sit safely before the Estimated Liquidation Price — lower leverage or tighten Stop Loss";
const fallbackPreferences = { zone: "UTC", density: "comfortable", stale: 15, chime: false, notification: false };
let preferences = readPreferences();
let snapshot = null;
let activeView = "desk";
let curveRange = "24H";
let serverOffset = 0;
let lastSnapshot = null;
let etag = null;
let streamState = "CONNECTING";
let pollTimer = null;
let snapshotRequest = null;
let toastTimer;
let sound;
let source = null;
let connectionStarted = 0;
let lastPushReceipt = 0;
let lastPushTs = null;
let lastHeartbeatReceipt = 0;
let lastHeartbeatTs = null;
let reconnectTimer = null;
let reconnectStep = 0;
let reconnectCount = 0;
let marketFilter = null;
let lastConfirmReceipt = null;
const pageStarted = Date.now();
const { deskFreshness, blockedWhenStale, freshnessLabel } = window.SentinelFreshness;
const STALE_ACTION_ERROR = "Dashboard data is stale. Retry and wait for a fresh snapshot before placing or changing a trade.";
const pendingOutcomes = new Map();

const number = (value, digits = 2, signed = false) => Number.isFinite(value)
  ? value.toLocaleString("en-US", { minimumFractionDigits: digits, maximumFractionDigits: digits,
    signDisplay: signed ? "exceptZero" : "auto" }) : "—";
const usd = (value, signed = false) => Number.isFinite(value)
  ? value.toLocaleString("en-US", { style: "currency", currency: "USD", signDisplay: signed ? "exceptZero" : "auto" }) : "—";
const percent = (value, signed = false) => Number.isFinite(value) ? number(value, 2, signed) + "%" : "—";
const marginName = mode => mode === "ISOLATED" ? "Isolated" : "Cross";
const leverageLabel = (mode, multiple) => marginName(mode) + " " + multiple + "x";
const tradeLeverage = position => position.market_type === "perp"
  ? leverageLabel(position.margin_mode, position.leverage ?? 1) : "1x";
const marginUsed = position => position.margin_used_usd ?? position.qty * position.entry_price;
const marginReserved = open => open.reduce((sum, position) => sum + marginUsed(position) + position.fees_usd, 0);
const ideaName = trigger => ({CATALYST:"News Catalyst", MOVER:"Big Mover", TECHNICAL:"Price Signal",
  CONFLUENCE:"News + Price Signal", MANUAL:"Discretionary Order"}[trigger] ?? trigger);
const price = value => number(value, Math.abs(value) >= 1000 ? 2 : Math.abs(value) >= 1 ? 3 :
  Math.abs(value) >= 0.0001 ? 6 : 10);
const tone = value => value > 0 ? "green-text" : value < 0 ? "rose-text" : "";
const lower = value => String(value ?? "").toLowerCase();
const serverNow = () => Date.now() + serverOffset;
const age = ts => Number.isFinite(ts) ? Math.max(0, (serverNow() - ts) / 1000) : null;

function duration(value, exact = false) {
  if (!Number.isFinite(value)) return "—";
  const s = Math.max(0, Math.floor(value));
  if (s < 60) return s + "s";
  if (s < 3600) return Math.floor(s / 60) + "m" + (exact ? " " + s % 60 + "s" : "");
  if (s < 86400) return exact ? Math.floor(s / 3600) + "h " + Math.floor(s / 60) % 60 + "m " + s % 60 + "s"
    : (s / 3600).toFixed(1) + "h";
  return exact ? Math.floor(s / 86400) + "d " + Math.floor(s / 3600) % 24 + "h " + Math.floor(s / 60) % 60 + "m " + s % 60 + "s"
    : (s / 86400).toFixed(1) + "d";
}

function stamp(ts, timeOnly = false) {
  if (!Number.isFinite(ts)) return "—";
  const iso = new Date(ts + (preferences.zone === "PKT" ? 18000000 : 0)).toISOString();
  return (timeOnly ? iso.slice(11, 19) : iso.slice(0, 19).replace("T", " ")) + " " + preferences.zone;
}

function el(tag, className, text) {
  const item = document.createElement(tag);
  if (className) item.className = className;
  if (text !== undefined && text !== null) item.textContent = text;
  return item;
}

function text(id, value) {
  $(id).textContent = value;
}

function badge(label, style = "") {
  return el("span", "badge " + style, label);
}

function action(label, fn, className = "button") {
  const button = el("button", className, label);
  button.type = "button";
  button.addEventListener("click", fn);
  return button;
}

function safeLink(value, label, className) {
  try {
    const url = new URL(value);
    if (url.protocol === "http:" || url.protocol === "https:") {
      const link = el("a", className, label);
      link.href = url.href;
      link.target = "_blank";
      link.rel = "noopener noreferrer";
      return link;
    }
  } catch { /* Invalid provider URL is rendered as text. */ }
  return el("span", className, label);
}

function metric(label, value, className = "") {
  const node = el("div", "metric");
  node.append(el("small", "", label), el("strong", "mono " + className, value));
  return node;
}

function empty(root, label) {
  root.replaceChildren(el("p", "empty", label));
}

function cell(value, className = "") {
  const td = el("td", className);
  if (value instanceof Node) td.append(value);
  else td.textContent = value ?? "—";
  return td;
}

function table(id, items, columns, width, emptyLabel) {
  const body = $(id);
  if (!items.length) {
    const row = el("tr");
    const column = cell(emptyLabel, "empty");
    column.colSpan = width;
    row.append(column);
    body.replaceChildren(row);
    return;
  }
  body.replaceChildren(...items.map(item => {
    const row = el("tr");
    row.append(...columns(item).map(value => Array.isArray(value) ? cell(...value) : cell(value)));
    return row;
  }));
}

function selected(selector, field, value) {
  nodes(selector).forEach(node => node.setAttribute("aria-pressed", String(node.dataset[field] === value)));
}

function notify(message, error = false) {
  const toast = $("toast");
  toast.textContent = message;
  toast.className = "toast " + (error ? "rose" : "");
  toast.hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { toast.hidden = true; }, 4600);
}

function confirmAction(title, summary, label, danger = false) {
  const dialog = $("confirm-dialog");
  if (dialog.open) return Promise.resolve(false);
  text("confirm-title", title);
  text("confirm-summary", summary);
  const accept = $("confirm-action");
  accept.textContent = label;
  accept.className = "button " + (danger ? "danger" : "primary");
  dialog.returnValue = "";
  return new Promise(resolve => {
    dialog.addEventListener("close", () => resolve(dialog.returnValue === "confirm"), { once: true });
    dialog.showModal();
  });
}

async function post(path, payload) {
  if (blockedWhenStale(path) && !deskState().fresh) throw Error(STALE_ACTION_ERROR);
  const response = await fetch(path, { method: "POST", headers: {
    "Content-Type": "application/json", "X-Sentinel-Action": "1",
  }, body: JSON.stringify(payload) });
  const data = await response.json().catch(() => null);
  if (!response.ok) throw Error(data?.error || "HTTP " + response.status);
  return data;
}

function setStream(state) {
  streamState = state;
  renderFreshness();
  renderDiagnostics();
}

function deskState() {
  return deskFreshness({ nowMs: Date.now(), online: navigator.onLine !== false, startedMs: pageStarted,
    lastConfirmMs: lastConfirmReceipt, streamOpen: streamState === "Live" && source?.readyState === EventSource.OPEN });
}

function confirmSnapshot() {
  lastConfirmReceipt = Date.now();
  renderFreshness();
}

const freshnessTone = { Live: "live", Syncing: "syncing", Reconnecting: "reconnecting", Stale: "reconnecting", Disconnected: "rose" };
let freshnessSignature = "";

function renderFreshness() {
  const view = deskState();
  const label = freshnessLabel(view);
  const staleData = lastConfirmReceipt !== null && !view.fresh;
  const signature = label + "|" + view.retry + "|" + staleData;
  if (signature === freshnessSignature) return view;
  freshnessSignature = signature;
  text("stream-text", label);
  $("stream-badge").className = "status " + freshnessTone[view.state];
  $("stream-badge").title = view.ageMs === null ? "No snapshot received yet"
    : "Last confirmed snapshot " + duration(view.ageMs / 1000, true) + " ago";
  $("stream-retry").hidden = !view.retry;
  document.body.dataset.freshness = staleData ? "stale" : view.fresh ? "fresh" : "waiting";
  return view;
}

function retryStream() {
  clearTimeout(reconnectTimer);
  reconnectTimer = null;
  reconnectStep = 0;
  connect();
  refresh(true);
}

function renderDiagnostics() {
  text("diag-stream", streamState);
  text("diag-time", stamp(lastSnapshot));
  const scan = snapshot?.last_scan;
  text("diag-scan", scan ? stamp(scan.ts_ms) + " · " + scan.checked_count + " checked · " +
    scan.candidates_count + " potential ideas" : "—");
  text("diag-etag", etag || "—");
  text("diag-reconnects", reconnectCount);
  text("diag-push", lastPushTs === null ? "Awaiting first push" :
    stamp(lastPushTs) + " · " + duration((Date.now() - lastPushReceipt) / 1000, true) + " old");
  text("diag-heartbeat", lastHeartbeatTs === null ? "Awaiting heartbeat" :
    stamp(lastHeartbeatTs) + " · " + duration((Date.now() - lastHeartbeatReceipt) / 1000, true) + " old");
}

function acceptSnapshot(data, nextTag) {
  if (!Number.isFinite(data?.server_ts_ms)) throw Error("Invalid dashboard snapshot");
  if (snapshot && data.server_ts_ms < snapshot.server_ts_ms) return;
  etag = nextTag ?? etag;
  lastSnapshot = data.server_ts_ms;
  serverOffset = data.server_ts_ms - Date.now();
  snapshot = data;
  const open = list(data.open_positions);
  const openIds = new Set(open.map(position => position.id));
  for (const id of queuedClose) if (!openIds.has(id)) queuedClose.delete(id);
  for (const position of open) if (Object.hasOwn(position, "close_requested")) queuedClose.delete(position.id);
  detectProposals(list(data.proposals));
  detectAlerts(list(data.price_alerts));
  reportProposalOutcomes(list(data.proposals));
  renderGlobal();
  renderView();
}

async function refresh(manual = false) {
  if (snapshotRequest) return snapshotRequest;
  snapshotRequest = (async () => {
    const headers = etag ? { "If-None-Match": etag } : {};
    try {
      const response = await fetch("/api/snapshot", { headers, cache: "no-store", signal: AbortSignal.timeout(6500) });
      if (response.status !== 304) {
        if (!response.ok) throw Error("HTTP " + response.status);
        acceptSnapshot(await response.json(), response.headers.get("ETag"));
      }
      if (snapshot) confirmSnapshot();
      if (manual) notify(response.status === 304 ? "Snapshot is current" : "Snapshot updated");
    } catch (error) {
      if (manual || !snapshot) notify("Snapshot unavailable · " + error.message, true);
    }
  })();
  try { await snapshotRequest; } finally { snapshotRequest = null; }
}

function startPolling() {
  if (pollTimer !== null) return;
  refresh();
  pollTimer = setInterval(() => refresh(), 3000);
}

function connect() {
  if (source) {
    source.close();
    source = null;
  }
  setStream("Syncing");
  startPolling();
  const connection = new EventSource("/api/stream");
  source = connection;
  connectionStarted = Date.now();
  connection.addEventListener("snapshot", event => {
    if (source !== connection) return;
    try {
      const data = JSON.parse(event.data);
      acceptSnapshot(data, event.lastEventId ? 'W/"' + event.lastEventId + '"' : null);
      confirmSnapshot();
      lastPushTs = data.server_ts_ms;
      lastPushReceipt = Date.now();
      reconnectStep = 0;
      clearInterval(pollTimer);
      pollTimer = null;
      setStream("Live");
    } catch {
      scheduleReconnect();
    }
  });
  connection.addEventListener("heartbeat", event => {
    if (source !== connection) return;
    try {
      const data = JSON.parse(event.data);
      if (!Number.isFinite(data?.server_ts_ms)) return;
      lastHeartbeatReceipt = Date.now();
      lastHeartbeatTs = data.server_ts_ms;
      serverOffset = lastHeartbeatTs - lastHeartbeatReceipt;
      if (snapshot) confirmSnapshot();
      reconnectStep = 0;
      clearInterval(pollTimer);
      pollTimer = null;
      setStream("Live");
    } catch {
      scheduleReconnect();
    }
  });
  connection.onerror = () => { if (source === connection) scheduleReconnect(); };
}

function scheduleReconnect() {
  if (reconnectTimer !== null) return;
  source?.close();
  source = null;
  reconnectCount += 1;
  setStream("Reconnecting");
  startPolling();
  const delay = Math.min(10000, 1000 * 2 ** reconnectStep);
  reconnectStep = Math.min(4, reconnectStep + 1);
  reconnectTimer = setTimeout(() => {
    reconnectTimer = null;
    connect();
  }, delay);
}

function watchStream() {
  if (source && (source.readyState === EventSource.CLOSED ||
      Date.now() - Math.max(connectionStarted, lastPushReceipt, lastHeartbeatReceipt) >= 25000)) scheduleReconnect();
}

function revalidate() {
  refresh();
  watchStream();
}

function showView(view, updateHash = true) {
  if (!viewNames.includes(view)) return;
  activeView = view;
  for (const key of viewNames) {
    $("view-" + key).hidden = key !== view;
    $("tab-" + key).setAttribute("aria-selected", String(key === view));
    $("tab-" + key).tabIndex = key === view ? 0 : -1;
  }
  if (updateHash) history.replaceState(null, "", "#" + view);
  window.scrollTo(0, 0);
  renderView();
}

function renderView() {
  if (!snapshot) return;
  const renderers = { desk: renderDesk, proposals: renderProposals, markets: renderMarkets,
    journal: renderJournal, settings: renderSettings };
  renderers[activeView]();
  if ($("order-ticket").open) renderTicket();
}

function globalBadge(id, label, style) {
  text(id,label);
  $(id).className = "badge " + (style ?? "");
}

function renderGlobal() {
  const mode = snapshot.settings?.execution_mode;
  const regime = snapshot.regime?.macro_state;
  const closed = snapshot.regime?.details?.us_core_session_open === false;
  text("mode-badge", {MANUAL: "Manual", AUTO: "Auto", PAUSED: "Paused"}[mode] ?? "—");
  $("mode-badge").classList.toggle("live", mode === "AUTO");
  $("mode-badge").classList.toggle("amber", mode === "PAUSED");
  const label = {RISK_ON: "Risk-On", RISK_OFF: "Risk-Off", MARKET_CLOSED: "Market Closed", NEUTRAL: "Neutral"}[regime];
  text("regime-badge", [label, closed && regime !== "MARKET_CLOSED" ? "Market Closed" : ""].filter(Boolean).join(" · "));
  const vol = snapshot.regime?.vol_state;
  text("vol-badge", vol ? " · " + vol + " vol" : "");
  $("halt-badge").hidden = !snapshot.account?.halted_ts_ms;
  const watch = snapshot.watchdog;
  const alerts = watch?.open_count ?? 0;
  $("watchdog-alerts").hidden = !alerts;
  text("watchdog-alerts", alerts + (alerts === 1 ? " alert" : " alerts"));
  $("watchdog-alerts").classList.toggle("reconnecting", alerts > 0 && !list(watch?.incidents).some(row => row.status === "OPEN" && row.severity === "CRITICAL"));
  $("watchdog-alerts").classList.toggle("rose", list(watch?.incidents).some(row => row.status === "OPEN" && row.severity === "CRITICAL"));
  text("nav-pending", list(snapshot.proposals).filter(p => p.status === "PENDING").length);
}

function tick() {
  $("clock").textContent = preferences.zone;
  $("clock").title = stamp(serverNow(), true);
  if (activeView === "desk") {
    text("desk-timestamp", lastConfirmReceipt === null ? "Waiting for snapshot" :
      "Snapshot " + stamp(lastSnapshot, true) + ", confirmed " + duration((Date.now() - lastConfirmReceipt) / 1000, true) + " ago");
    renderDeskEvent();
    text("regime-age", snapshot?.regime ? duration(age(snapshot.regime.ts_ms), true) + " old" : "—");
    for (const node of nodes("#quote-freshness [data-delayed]")) {
      const seconds = node.dataset.time ? age(Number(node.dataset.time)) : null;
      const delayed = node.dataset.delayed === "1";
      const stale = node.dataset.stale === "1" && seconds > preferences.stale;
      node.textContent = (delayed ? "DELAYED" : stale ? "STALE" : seconds === null ? "—" : "LIVE") +
        (seconds === null ? "" : " " + duration(seconds, true));
      node.className = delayed || stale ? "amber-text" : seconds === null ? "meta" : "green-text";
      node.parentElement.className = "freshness-row " + (delayed ? "delayed" : stale ? "stale" : seconds === null ? "" : "live");
    }
  }
  if (activeView === "markets") {
    updateFreshness();
    updateReleaseCountdowns();
  }
  for (const time of $("view-" + activeView).querySelectorAll("[data-order-expires]")) {
    const remaining = (Number(time.dataset.orderExpires) - serverNow()) / 1000;
    time.textContent = remaining <= 0 ? "Expiring" : "Expires in " + duration(remaining, true);
  }
  for (const time of $("view-" + activeView).querySelectorAll("[data-expires]")) {
    const remaining = (Number(time.dataset.expires) - serverNow()) / 1000;
    time.textContent = remaining <= 0 ? "Expired" : duration(remaining, true);
    if (remaining <= 0) for (const button of time.closest(".proposal-row").querySelectorAll("button")) button.disabled = true;
  }
  if ($("order-ticket").open) {
    renderTicket();
    if (manualOrder?.quote && !manualOrder.busy && manualOrder.market !== "equity_sim" &&
        !manualTicketQuote() && Date.now() - manualOrder.lastLookup > 3000) fetchTicketPrice(false);
  }
  if ($("manage-position-drawer").open) renderManage();
  if (activeView === "settings") {
    renderDiagnostics();
    for (const time of nodes("[data-integration-tested]")) {
      time.textContent="Tested " + duration(age(Number(time.dataset.integrationTested))) + " ago";
    }
  }
}

const inFlightClose = new Set();
const queuedClose = new Set();

const autoOutcome = {FILLED:"Filled", QUEUED:"Queued", WAITED:"Waited", FAILED:"Failed", UNKNOWN:"Unknown"};
const autoOutcomeTone = {FILLED:"green-text", FAILED:"rose-text", WAITED:"amber-text"};

function jumpToProposal(id) {
  const row = list(snapshot?.proposals).find(p => p.id === id);
  proposalView = row?.status === "PENDING" ? "PENDING" : "HISTORY";
  selected("[data-proposal-view]","proposalView",proposalView);
  $("proposal-search").value = "#" + id;
  showView("proposals");
}

function jumpToPosition(id) {
  if (list(snapshot?.open_positions).some(p => p.id === id)) return openManage(id);
  showView("journal");
  $("closed-body").closest("article")?.scrollIntoView({block:"start"});
}

function autoLinks(row) {
  const box = el("span");
  box.append(action("Proposal #" + row.proposal_id, () => jumpToProposal(row.proposal_id), "link-button"));
  if (row.position_id) box.append(document.createTextNode(", "),
    action("Position #" + row.position_id, () => jumpToPosition(row.position_id), "link-button"));
  return box;
}

let autoSignature = "";
function renderAutoActivity() {
  const activity = snapshot.auto_activity;
  $("auto-card").hidden = !activity;
  if (!activity) return;
  const signature = JSON.stringify([activity, snapshot.auto_readiness, preferences.zone]);
  if (signature === autoSignature) return;
  autoSignature = signature;
  text("auto-mode", {MANUAL:"Manual review", AUTO:"Auto", PAUSED:"Paused"}[activity.mode] ?? "—");
  text("auto-blocks", activity.entry_blocks.length ? activity.entry_blocks.map(b => b.text).join(" ") : "None");
  $("auto-blocks").className = activity.entry_blocks.length ? "amber-text" : "";
  text("auto-readiness", snapshot.auto_readiness ? readinessText(snapshot.auto_readiness, "") : "Not recorded");
  text("auto-today", Number.isFinite(activity.daily_cap)
    ? number(activity.used_today,0) + " of " + number(activity.daily_cap,0) + " used" : number(activity.used_today,0));
  const last = activity.last_fill;
  if (last) {
    const line = el("span");
    line.append(document.createTextNode(last.symbol + " " + (last.direction === "LONG" ? "Long" : "Short") + ", "
      + stamp(last.ts_ms) + ", "), autoLinks(last));
    $("auto-last").replaceChildren(line);
  } else text("auto-last", "None yet");
  table("auto-body", activity.recent, row => [
    [stamp(row.ts_ms ?? row.created_ts_ms),"mono"],
    autoIdea(row),
    [number(row.score,0),"num mono"],
    [autoOutcome[row.outcome] ?? row.outcome, autoOutcomeTone[row.outcome] ?? ""],
    row.text,
  ], 5, activity.mode === "AUTO" ? "No ideas evaluated under AUTO yet" : "No ideas were evaluated under AUTO recently");
}

function autoIdea(row) {
  const box = el("span");
  box.append(el("strong","",row.symbol), document.createTextNode(" " + (row.direction === "LONG" ? "Long" : "Short") + " "),
    autoLinks(row));
  return box;
}

function renderDesk() {
  renderSeasons();
  renderGraduation();
  renderAutoActivity();
  const account = snapshot.account || {};
  const score = account.scorecard || {};
  const equity = usd(account.equity_usd);
  if (Number.isFinite(account.equity_usd)) {
    const split = equity.lastIndexOf(".");
    $("hero-equity").replaceChildren(document.createTextNode(equity.slice(0,split)),el("small","",equity.slice(split)));
  } else text("hero-equity",equity);
  for (const [id, value] of [["hero-pnl",score.net_pnl_total_usd],["hero-day",score.net_pnl_24h_usd]]) {
    text(id,usd(value,true));
    $(id).className = "mono " + tone(value);
  }
  renderGauge(account);
  renderScorecard(score);
  renderChart();
  renderRegime();
  renderOpen();
  renderPulse();
  renderPriority();
  tick();
}

function renderGauge(account) {
  const ceiling = 15;
  const drawdown = account.drawdown_pct;
  const halted = Boolean(account.halted_ts_ms);
  const known = Number.isFinite(drawdown);
  const svg = svgNode("svg", {viewBox:"0 0 112 69", role:"img",
    "aria-label":"Drawdown " + percent(drawdown) + " · breaker ceiling " + percent(ceiling)});
  const arc = {d:"M 10 57 A 46 46 0 0 1 102 57", fill:"none", "stroke-width":7, "stroke-linecap":"round"};
  svg.append(svgNode("path", {...arc, stroke:"#27272f"}));
  if (known && drawdown > 0) {
    svg.append(svgNode("path", {...arc, stroke:halted ? "#f47174" : "#b18cfe", pathLength:100,
      "stroke-dasharray":Math.min(100, 100 * drawdown / ceiling) + " 100"}));
  }
  svg.append(svgNode("text", {x:56,y:53,"text-anchor":"middle"}, percent(drawdown)));
  $("risk-gauge").replaceChildren(svg);
  text("risk-state", halted ? "HALTED" : known ?
    percent(drawdown) + " down · " + percent(Math.max(0, ceiling - drawdown)) + " left before auto-pause" : "Awaiting account data");
  $("risk-state").classList.toggle("rose-text", halted);
  renderPeriodLoss(account);
}

const SOFT_REASONS = {DAILY_LOSS_LIMIT:"today's loss reached the daily limit",
  WEEKLY_LOSS_LIMIT:"this week's loss reached the weekly limit", FLATTEN_ALL:"you asked to flatten all trades"};

function lossLine(loss, limit) {
  if (!Number.isFinite(limit)) return "—";
  if (limit === 0) return "Off";
  return "-" + number(loss ?? 0, 2) + "% of " + number(limit, 1) + "%";
}

function renderPeriodLoss(account) {
  const settings = snapshot.settings ?? {};
  const known = "daily_loss_limit_pct" in settings;
  text("period-loss", known ? "Daily " + lossLine(account.daily_loss_pct, settings.daily_loss_limit_pct)
    + "\nWeekly " + lossLine(account.weekly_loss_pct, settings.weekly_loss_limit_pct) : "");
  const banner = $("soft-pause-banner");
  const reason = account.soft_pause_reason;
  banner.hidden = !reason || settings.execution_mode !== "PAUSED";
  if (!banner.hidden) banner.textContent = "Desk paused at " + stamp(account.soft_pause_ts_ms, true) + " because "
    + (SOFT_REASONS[reason] ?? lower(reason)) + ". Exits still run. Resume in Settings when you're ready.";
}

async function flattenAll() {
  const open = list(snapshot?.open_positions);
  const count = open.length;
  const first = "This queues a full close for " + (count === 1 ? "your 1 open paper trade" : "all " + count + " open paper trades")
    + " at the next available quote and switches the desk to Paused. New entries stay blocked until you resume.";
  if (!await confirmAction("Flatten all and pause?", first, "Continue", true)) return;
  if (!await confirmAction("Confirm flatten all", "Close " + (count === 1 ? "1 trade" : count + " trades")
    + " and pause the desk now? This cannot be undone.", "Flatten All & Pause", true)) return;
  try {
    const result = await post("/api/desk/flatten-all", {});
    notify("Desk paused. " + result.queued_position_ids.length + " close(s) queued"
      + (result.already_queued_count ? ", " + result.already_queued_count + " already queued." : "."));
    await refresh();
  } catch (error) {
    notify(error.message, true);
  }
}

function renderExposure(open) {
  const exposure = snapshot.portfolio_exposure;
  const box = $("exposure");
  box.hidden = !open.length || !exposure;
  if (box.hidden) return;
  const {long_notional_usd: longs, short_notional_usd: shorts, net_notional_usd: net, gross_notional_usd: gross} = exposure;
  text("exposure-text", "Long " + usd(longs) + ", short " + usd(shorts) + ", net " + usd(net, true));
  const [longBar, shortBar] = $("exposure-bar").children;
  longBar.style.width = (gross > 0 ? 100 * longs / gross : 0) + "%";
  shortBar.style.width = (gross > 0 ? 100 * shorts / gross : 0) + "%";
  $("exposure-bar").title = "Long " + usd(longs) + " and short " + usd(shorts) + " at current prices";
}

function renderScorecard(score) {
  const measures = [
    ["Win rate", percent(score.win_rate_pct), score.win_rate_pct / 100, "100% scale"],
    ["Profit factor", number(score.profit_factor), score.profit_factor / 2, "0–2.0×"],
  ];
  const lines = measures.map(([label,value,fraction,scale],index) => {
    const track = el("span", "score-segments");
    track.title = scale;
    track.setAttribute("aria-hidden","true");
    for (let i=0; i<12; i++) track.append(el("i", i < Math.round(fraction * 12) ? "filled" : ""));
    const meter = el("span","score-meter");
    meter.append(track);
    if (index === 1) meter.append(el("small","micro score-scale",scale));
    const row = el("div","scorecard-line");
    row.append(el("span","",label), meter, el("strong","",value));
    return row;
  });
  const trades = el("div","scorecard-line");
  const breakdown = el("span","score-meter");
  const bar = el("span","trade-breakdown");
  const { wins, losses } = score;
  if (Number.isFinite(wins) && Number.isFinite(losses)) {
    const settled = wins + losses;
    if (settled) {
      const won = el("i","trade-wins"), lost = el("i","trade-losses");
      won.style.flexGrow = wins;
      lost.style.flexGrow = losses;
      bar.append(won,lost);
    }
    bar.setAttribute("aria-hidden","true");
    breakdown.append(bar,el("small","trade-breakdown-label",wins + "W · " + losses + "L"));
  }
  trades.append(el("span","","Closed trades"),breakdown,el("strong","badge trade-count",number(score.trades_total,0)));
  $("performance-tiles").replaceChildren(...lines,trades);
}

function renderRegime() {
  const r = snapshot.regime;
  const region = $("regime-metrics");
  if (r) {
    region.replaceChildren(metric("SPX", percent(r.spx_change_pct,true), tone(r.spx_change_pct)),
      metric("VIX", number(r.vix_level)), metric("WTI Oil", percent(r.oil_change_pct,true), tone(r.oil_change_pct)),
      metric("DXY", percent(r.dxy_change_pct,true), tone(r.dxy_change_pct)));
  } else empty(region, "Awaiting a regime snapshot");
  text("regime-time", r ? stamp(r.ts_ms,true) : "");
  const playbook = snapshot.market_intel?.active_playbook;
  $("playbook-note").hidden = !playbook?.active;
  text("playbook-note", playbook?.active ? number(playbook.factor, 2).replace(/\.?0+$/, "") + "× risk active ("
    + playbook.reasons.join(", ") + "). New ideas suggest smaller size." : "");
  const tape = snapshot.market_tape;
  $("quote-freshness").replaceChildren(...[
    ["Crypto", list(tape?.crypto), "received_ts_ms", true],
    ["Macro", list(tape?.macro), "source_ts_ms", false],
    ["Equities", list(snapshot.equity_tape).filter(row => row.is_watchlist), "source_ts_ms", false],
  ].map(([label,rows,key,stale]) => {
    const times = rows.map(row => row[key]).filter(Number.isFinite);
    const oldest = times.length ? Math.min(...times) : null;
    const delayed = rows.some(row => Boolean(row.is_delayed));
    const line = el("div","freshness-row");
    const name = el("span","",label);
    const dot = el("i","dot " + (delayed ? "sand" : oldest === null ? "" : "mint"));
    name.prepend(dot);
    const value = el("span");
    value.dataset.delayed = delayed ? "1" : "0";
    value.dataset.stale = stale ? "1" : "0";
    value.dataset.time = oldest ?? "";
    line.title = "Age of the oldest available " + lower(label) + " quote";
    line.append(name,value);
    return line;
  }));
}

function renderOpen() {
  const open = list(snapshot.open_positions);
  const equity = snapshot.account?.equity_usd;
  const capacity = Number.isFinite(equity) && snapshot.paper_limits
    ? Math.max(0, equity * snapshot.paper_limits.max_portfolio_notional_x) : null;
  text("open-count", open.length ? open.length + " open" : "No open trades");
  $("open-count").classList.toggle("flat", open.length === 0);
  const margins = open.map(marginUsed);
  const total = margins.every(Number.isFinite) ? margins.reduce((sum, value) => sum + value, 0) : null;
  $("capital-meter").replaceChildren(...(capacity > 0 ? margins.map((value, i) => {
    const segment = el("span");
    segment.style.width = 100 * Math.min(1, value / Math.max(capacity, total)) + "%";
    segment.style.backgroundColor = ["#b18cfe","#8a77b3","#66617c"][i % 3];
    segment.title = open[i].symbol + " · " + usd(value) + " margin used";
    return segment;
  }) : []));
  const orderReserve = snapshot.account?.reserved_order_margin_usd ?? 0;
  const available = capacity === null ? null : Math.max(0, capacity - marginReserved(open) - orderReserve);
  $("capital-labels").replaceChildren(el("strong", "", "Margin Used " + usd(total)),
    ...(orderReserve > 0 ? [el("span", "", "Order Margin Reserved " + usd(orderReserve))] : []),
    el("span", "", "Available Margin " + usd(available)));
  renderWorkingOrders();
  const ratio = snapshot.account?.margin_ratio_pct;
  $("margin-ratio").hidden = !open.some(position => position.market_type === "perp" && position.leverage > 1);
  globalBadge("margin-ratio", "Margin Ratio " + percent(ratio), ratio >= 80 ? "amber" : "");
  renderExposure(open);
  const body = $("open-body");
  if (body.contains(document.activeElement)) return;
  body.replaceChildren(...open.map(p => {
    const manage = action("Manage", () => openManage(p.id));
    manage.setAttribute("aria-label","Manage " + p.symbol);
    const row = el("div","position-row");
    const size = el("span","meta position-size");
    size.append(badge(tradeLeverage(p)));
    if (Number.isFinite(p.liquidation_price)) {
      const liq = el("span", "", "Liq $" + price(p.liquidation_price));
      liq.title = "Estimated paper liquidation price";
      size.append(liq);
    }
    if (Number.isFinite(p.tp1_price)) {
      const scaled = el("span", "tp1-note", p.tp1_hit ? (p.auto_breakeven_on_tp1 ? "TP1 hit, stop at breakeven" : "TP1 hit")
        : "TP1 " + price(p.tp1_price));
      scaled.title = p.tp1_hit ? "The first take-profit slice has filled" : "Takes " + number(p.tp1_close_pct, 0)
        + "% off at " + price(p.tp1_price) + (p.auto_breakeven_on_tp1 ? ", then moves the stop to breakeven" : "");
      size.append(scaled);
    }
    row.append(el("strong","",p.symbol), el("span",p.direction === "LONG" ? "green-text" : "rose-text",p.direction),
      size, el("span",tone(p.unrealized_pnl_usd),usd(p.unrealized_pnl_usd,true)), manage);
    return row;
  }));
}

function livePrice(symbol, market) {
  if (market === "equity_sim") return list(snapshot.equity_tape).find(row => row.symbol === symbol)?.price ?? null;
  const row = list(snapshot.market_tape?.crypto).find(item => item.symbol === symbol && item.market_type === market);
  return row && Number.isFinite(row.bid) && Number.isFinite(row.ask) ? (row.bid + row.ask) / 2 : null;
}

async function cancelWorkingOrder(order) {
  if (!await confirmAction("Cancel " + order.symbol + " order?", "The " + (order.order_type === "LIMIT" ? "Limit" : "Stop Entry")
    + " order at " + price(order.trigger_price) + " stops working and its reserved margin is released.", "Cancel Order", true)) return;
  try {
    await post("/api/orders/" + order.id + "/cancel", {});
    notify("Order cancelled");
    await refresh();
  } catch (error) {
    notify(error.message, true);
  }
}

function renderWorkingOrders() {
  const working = list(snapshot.working_orders).filter(row => row.status === "WORKING");
  $("working-orders").hidden = !working.length;
  text("working-title", "Working Orders (" + working.length + ")");
  const body = $("working-body");
  if (body.contains(document.activeElement)) return;
  body.replaceChildren(...working.map(order => {
    const row = el("div", "position-row working-row");
    const current = livePrice(order.symbol, order.market_type);
    const distance = Number.isFinite(current) ? 100 * (order.trigger_price / current - 1) : null;
    const detail = el("span", "meta position-size");
    detail.append(el("span", "", (order.order_type === "LIMIT" ? "Limit " : "Stop Entry ") + price(order.trigger_price)),
      el("span", "", Number.isFinite(distance) ? percent(distance, true) + " away" : "No live price"),
      el("span", "", usd(order.reserved_margin_usd) + " reserved"));
    const expiry = el("span", "meta mono");
    expiry.dataset.orderExpires = order.expires_ts_ms;
    expiry.textContent = "Expires in " + duration(Math.max(0, order.expires_ts_ms - serverNow()) / 1000, true);
    const cancel = action("Cancel", () => cancelWorkingOrder(order));
    cancel.setAttribute("aria-label", "Cancel working order for " + order.symbol);
    row.append(el("strong", "", order.symbol), el("span", order.direction === "LONG" ? "green-text" : "rose-text", order.direction),
      detail, expiry, cancel);
    return row;
  }));
}

function renderPulse() {
  const root = $("market-pulse");
  const tape = snapshot.market_tape;
  const entries = ["BTC","ETH","SOL","NVDA","SPY","CL=F"].map(label => {
    const crypto = ["BTC","ETH","SOL"].includes(label);
    const symbol = crypto ? label + "USDT" : label;
    const matches = list(tape?.crypto).filter(row => row.symbol === symbol);
    const row = crypto ? matches.find(item => lower(item.market_type) === "spot") ?? matches[0]
      : list(snapshot.equity_tape).find(item => item.symbol === symbol) ??
        list(tape?.macro).find(item => item.symbol === symbol);
    const mark = crypto && Number.isFinite(row?.bid) && Number.isFinite(row?.ask) ? (row.bid + row.ask) / 2 : row?.price;
    const change = crypto ? row?.day_change_pct
      : row?.day_change_pct ?? row?.change_pct;
    return {label,symbol,mark,change,delayed:Boolean(row?.is_delayed)};
  });
  if (!root.children.length) {
    for (const {label,symbol} of entries) {
      const button = action("", () => {
        marketFilter = symbol;
        $("equity-search").value = "";
        showView("markets");
      }, "pulse-item");
      button.setAttribute("aria-label","Filter Markets to " + symbol);
      const quote = el("span","pulse-quote");
      quote.append(el("small","",label),el("strong"));
      const change = el("span","pulse-change");
      change.append(el("span","pulse-delta"), el("span","pulse-delay","DEL"));
      button.append(el("span","pulse-chip",label === "CL=F" ? "OIL" : label),quote,change);
      root.append(button);
    }
  }
  entries.forEach(({mark,change,delayed},i) => {
    const button = root.children[i];
    button.querySelector("strong").textContent = price(mark);
    const delta = button.querySelector(".pulse-delta");
    delta.className = "pulse-delta " + tone(change);
    delta.textContent = Number.isFinite(change) ? percent(change,true) : "";
    button.querySelector(".pulse-delay").hidden = !delayed;
  });
}

function managedPosition() {
  return list(snapshot?.open_positions).find(position=>position.id===manageDraft?.id);
}

function loadProtection(position) {
  manageDraft.stop=position.stop_loss;
  manageDraft.target=position.take_profit;
  manageDraft.trailing=position.trailing_stop_pct ?? null;
  $("manage-stop").value=manageDraft.stop;
  $("manage-target").value=manageDraft.target;
  $("manage-trail-on").checked=manageDraft.trailing !== null;
  $("manage-trail").value=manageDraft.trailing ?? 1;
}

function openManage(id) {
  manageDraft={id,pct:100,busy:false,history:""};
  const position=managedPosition();
  if (!position) return;
  text("manage-title","Manage " + position.symbol);
  text("manage-message","");
  loadProtection(position);
  $("manage-history").replaceChildren();
  $("manage-position-drawer").showModal();
  renderManage();
}

function protectionChanges() {
  const stop=$("manage-stop").valueAsNumber;
  const target=$("manage-target").valueAsNumber;
  const trailing=$("manage-trail-on").checked ? $("manage-trail").valueAsNumber : null;
  const payload={};
  if (stop!==manageDraft.stop) payload.stop_loss=stop;
  if (target!==manageDraft.target) payload.take_profit=target;
  if (trailing!==manageDraft.trailing) payload.trailing_stop_pct=trailing;
  return payload;
}

function renderManage() {
  if (!manageDraft || !$("manage-position-drawer").open) return;
  const p=managedPosition();
  const limits=snapshot.paper_limits;
  const quote=p && limits ? ticketQuote(p,serverNow(),limits.max_quote_age_ms) : null;
  const executable=quote && (!quote.is_delayed || p.market_type==="equity_sim" || p.leverage===1);
  const sign=p?.direction==="SHORT" ? -1 : 1;
  const touch=executable ? (sign===1 ? quote.bid : quote.ask) : null;
  const fee=p && limits ? (limits.taker_fee_bps[p.market_type] ?? 0)/10000 : 0;
  const slip=(limits?.slippage_bps ?? 0)/10000;
  const breakeven=p ? p.entry_price*(1+sign*(2*fee+slip)) : null;
  const busy=manageDraft.busy || inFlightClose.has(manageDraft.id);
  const trail=$("manage-trail-on").checked;
  $("manage-trail-controls").hidden=$("manage-trail").disabled=!trail;
  text("manage-price",price(touch));
  text("manage-pnl",usd(p?.unrealized_pnl_usd,true));
  $("manage-pnl").className="mono "+tone(p?.unrealized_pnl_usd);
  text("manage-margin",p ? (p.market_type==="perp" ? marginName(p.margin_mode)+" · "+p.leverage+"x" : "1x") : "—");
  text("manage-liq",price(p?.liquidation_price));
  if (p) setChart("manage", p.symbol, p.market_type, bracketLevels(p.entry_price, $("manage-stop").valueAsNumber,
    $("manage-target").valueAsNumber, p.leverage > 1 ? p.liquidation_price : null));
  const current=deskState().fresh;
  $("manage-save").disabled=!p || busy || !current || !Object.keys(protectionChanges()).length;
  $("manage-breakeven").disabled=!p || busy || !current || !executable || sign*(touch-breakeven)<=0;
  $("manage-breakeven").title=!current ? "Waiting for a fresh snapshot." :
    !executable || sign*(touch-breakeven)<=0 ? "Price must be in profit first." : "";
  $("manage-save").title=current ? "" : "Waiting for a fresh snapshot.";
  selected("[data-close-pct]","closePct",String(manageDraft.pct));
  const queued=p?.close_requested || queuedClose.has(manageDraft.id);
  $("manage-slice").disabled=!p || busy || Boolean(queued);
  text("manage-slice",queued ? "Close queued" : manageDraft.pct===100 ? "Close Position" : "Close Slice");
  const exit=executable ? touch*(1-sign*slip) : null;
  const net=executable ? sign*(exit-p.entry_price)*p.qty + p.funding_usd-p.fees_usd-exit*p.qty*fee : null;
  const estimated=net!==null && p.margin_mode==="ISOLATED" && p.liquidation_price!=null ? Math.max(-p.margin_used_usd,net) : net;
  text("manage-estimate",estimated===null ? "—" : usd(estimated*manageDraft.pct/100,true));
  const partials=list(p?.partials);
  const signature=JSON.stringify(partials);
  if (signature!==manageDraft.history) {
    manageDraft.history=signature;
    $("manage-history").replaceChildren(...(partials.length ? partials.map(partial=>{
      const row=el("li","meta");
      row.append(el("span","",number(partial.close_pct,2)+"% · "+number(partial.qty_closed,6)+" units"),
        el("span",tone(partial.net_pnl_usd),usd(partial.net_pnl_usd,true)),
        el("time","",stamp(partial.ts_ms)));
      return row;
    }) : [el("li","meta","No partial closes yet.")]));
  }
  if (!p) text("manage-message","This paper position has closed.");
}

async function saveProtection(payload) {
  const draft=manageDraft;
  if (!draft || draft.busy || !managedPosition() || !Object.keys(payload).length) return;
  draft.busy=true;
  renderManage();
  try {
    const updated=await post("/api/positions/"+draft.id+"/modify",payload);
    if (manageDraft===draft) {
      loadProtection(updated);
      text("manage-message","Protection updated.");
    }
    await refresh();
  } catch(error) {
    if (manageDraft===draft) text("manage-message",error.message);
  } finally {
    draft.busy=false;
    if (manageDraft===draft) renderManage();
  }
}

async function closePosition(position, pct) {
  if (inFlightClose.has(position.id)) return;
  if (!await confirmAction(pct === 100 ? "Close paper position?" : "Close " + pct + "% of this position?",
    position.symbol + " " + position.direction + "\nThis queues " + pct +
    "% of the remaining position at the next eligible quote.", "Queue close", true)) return;
  inFlightClose.add(position.id);
  renderOpen();
  try {
    await post("/api/positions/" + position.id + "/close", {close_pct:pct, note:"Manual dashboard close"});
    queuedClose.add(position.id);
    notify("Paper close queued for #" + position.id);
  } catch (error) { text("manage-message",error.message); notify("Close failed · " + error.message, true); }
  finally { inFlightClose.delete(position.id); renderOpen(); renderManage(); refresh(); }
}

function renderPriority() {
  const pending = list(snapshot.proposals).filter(p => p.status === "PENDING");
  const root = $("priority");
  text("desk-queue-count", pending.length);
  const ranked = pending.sort((a,b) => b.composite_score-a.composite_score || b.id-a.id).slice(0,6);
  mountProposals(root, ranked, priorityCards, "No pending proposals");
}

function svgNode(name, fields = {}, label) {
  const element = document.createElementNS("http://www.w3.org/2000/svg", name);
  Object.entries(fields).forEach(([key,value]) => element.setAttribute(key, value));
  if (label !== undefined) element.textContent = label;
  return element;
}

let chartSignature = "";
// Phase 16B/16C: self-improving AUTO, proving ground and attribution.
let learningMode = "ADVISORY";
let learnTab = "buckets";
let attribution = {scope:"season", dimension:"trigger_type", data:null, loadedAt:0, sort:{key:"edge_lift_r", ascending:false}, busy:false};
const ORIGIN_NAMES = {BASELINE:"Baseline", LEARNER:"Learned", ROLLBACK:"Rollback", USER:"You"};
const STATUS_NAMES = {PROPOSED:"Waiting for you", ACTIVE:"Active", SUPERSEDED:"Replaced", REJECTED:"Dismissed", ROLLED_BACK:"Rolled back"};
const GRAD_STATUS = {READY_FOR_LIVE_REVIEW:["Ready for Live Review", "green-text"], PROVING_IN_PROGRESS:["Proving in Progress", "lavender-text"],
  FAILED_CRITERIA:["Failed Criteria", "rose-text"]};

let mirrorMode = "SIM_ONLY";

function syncRealismInputs(state) {
  $("realism-fields").hidden = !("venue_mirror_mode" in state);
  if (!("venue_mirror_mode" in state)) return;
  mirrorMode = state.venue_mirror_mode;
  selected("[data-mirror-mode]", "mirrorMode", mirrorMode);
  $("realism-autopause").checked = Boolean(state.reconcile_auto_pause_on_drift);
  $("realism-depth").value = state.max_depth_slippage_bps;
  $("realism-divergence").value = state.max_venue_divergence_pct;
}

function realismDirty(state) {
  return "venue_mirror_mode" in state && (mirrorMode !== state.venue_mirror_mode
    || $("realism-autopause").checked !== state.reconcile_auto_pause_on_drift
    || $("realism-depth").valueAsNumber !== state.max_depth_slippage_bps
    || $("realism-divergence").valueAsNumber !== state.max_venue_divergence_pct);
}

function realismPayload() {
  return {venue_mirror_mode:mirrorMode, reconcile_auto_pause_on_drift:$("realism-autopause").checked,
    max_depth_slippage_bps:$("realism-depth").valueAsNumber, max_venue_divergence_pct:$("realism-divergence").valueAsNumber};
}

const SYNC_STATUS = {OK:["In Sync","green-text"], REPAIRED:["Repaired","green-text"], DRIFT_DETECTED:["Drift Detected","rose-text"],
  ERROR:["Could not check","amber-text"]};

function renderFidelity() {
  const view = snapshot.reconciliation;
  $("fidelity-card").hidden = !view;
  if (!view) return;
  const fidelity = view.venue_fidelity ?? {};
  text("fidelity-count", number(fidelity.mirrored_count ?? 0, 0));
  text("fidelity-success", percent(fidelity.success_rate_pct));
  text("fidelity-drift", fidelity.avg_sim_vs_venue_bps == null ? "—" : number(fidelity.avg_sim_vs_venue_bps, 1, true) + " bps");
  text("fidelity-latency", fidelity.avg_latency_ms == null ? "—" : number(fidelity.avg_latency_ms, 0) + " ms");
  const venues = [["binance_demo", "Binance Demo"], ["alpaca_paper", "Alpaca Paper"]];
  table("sync-body", venues.map(([key, name]) => ({key, name, run:view.last_run_by_venue?.[key]})), row => {
    const [label, tone_] = view.mode !== "SHADOW_MIRROR" ? ["Sim Only", "meta"] : row.run ? SYNC_STATUS[row.run.status] : ["Not checked yet", "meta"];
    return [row.name, [label, tone_], [row.run ? stamp(row.run.ts_ms) : "—", "mono"],
      [row.run ? row.run.local_open_count + " vs " + row.run.venue_open_count : "—", "num"],
      [row.run ? number(row.run.orphaned_orders_cancelled, 0) : "—", "num"], row.run?.summary ?? ""];
  }, 6, "");
  $("reconcile-run").disabled = view.mode !== "SHADOW_MIRROR";
  const attention = list(view.attention);
  $("sync-attention").hidden = !attention.length;
  $("sync-attention").replaceChildren(...attention.map(row => el("p", "rose-text",
    row.symbol + " " + ({STOP:"stop", TAKE_PROFIT:"target", ENTRY:"entry", CLOSE:"close", PARTIAL_CLOSE:"partial close"}[row.role] ?? lower(row.role))
    + " on " + row.venue.replace("_", " ") + ": " + (row.status === "SUBMITTED" ? "outcome unknown, checking by client id"
      : lower(row.status) + (row.error_text ? " (" + row.error_text + ")" : "")) + ", " + stamp(row.updated_ts_ms))));
}

async function runReconcile() {
  $("reconcile-run").disabled = true;
  text("sync-message", "Checking…");
  try {
    const result = await post("/api/reconcile/run", {});
    text("sync-message", result.message ?? result.runs.map(run => run.venue.replace("_", " ") + ": " + run.summary).join(". "));
    await refresh();
  } catch (error) {
    text("sync-message", error.message);
  } finally {
    renderFidelity();
  }
}

function syncLearningInputs(state) {
  $("learning-fields").hidden = !("auto_self_improve_enabled" in state);
  if (!("auto_self_improve_enabled" in state)) return;
  $("learning-enabled").checked = Boolean(state.auto_self_improve_enabled);
  learningMode = state.learning_apply_mode;
  selected("[data-learning-mode]", "learningMode", learningMode);
  $("learning-cycle").value = state.learning_cycle_trades;
  $("learning-target").value = state.graduation_target_trades;
}

function learningDirty(state) {
  return "auto_self_improve_enabled" in state && ($("learning-enabled").checked !== state.auto_self_improve_enabled
    || learningMode !== state.learning_apply_mode || $("learning-cycle").valueAsNumber !== state.learning_cycle_trades
    || $("learning-target").valueAsNumber !== state.graduation_target_trades);
}

function learningPayload() {
  return {auto_self_improve_enabled:$("learning-enabled").checked, learning_apply_mode:learningMode,
    learning_cycle_trades:$("learning-cycle").valueAsNumber, graduation_target_trades:$("learning-target").valueAsNumber};
}

function describeDiff(diff) {
  const parts = [];
  for (const [key, change] of Object.entries(diff?.indicator_weights ?? {}))
    parts.push(indicatorName(key) + " weight " + change.from + " → " + change.to);
  if (diff?.auto_min_score) parts.push("Min score " + diff.auto_min_score.from + " → " + diff.auto_min_score.to);
  if (diff?.stop_atr_mult) parts.push("ATR stop " + diff.stop_atr_mult.from + "× → " + diff.stop_atr_mult.to + "×");
  for (const [key, change] of Object.entries(diff?.bucket_rules ?? {}))
    parts.push(key.split("|").join(" ") + ": " + bucketName(change.from) + " → " + bucketName(change.to));
  return parts.join("; ") || "No parameter changes";
}

function indicatorName(key) {
  return list(snapshot?.indicators).find(row => row.key === key)?.label ?? key.replaceAll("_", " ");
}

function bucketName(action, until) {
  if (action === "SUPPRESSED") return until && until > serverNow() ? "Auto-muted until " + stamp(until).slice(0, 16) : "Muted (cooldown over)";
  return action === "PROBE_HALF" ? "Half-size probe" : "Normal";
}

function holdoutText(validation) {
  const current = validation?.current_holdout, candidate = validation?.candidate_holdout;
  if (!current || !candidate || candidate.avg_net_r == null) return "—";
  const lift = candidate.avg_net_r - (current.avg_net_r ?? 0);
  return number(lift, 2, true) + "R on holdout (" + candidate.trades + " trades)";
}

function renderLearning() {
  const learning = snapshot.learning;
  $("learning-card").hidden = !learning;
  if (!learning) return;
  const state = currentSettings() ?? {};
  const active = learning.active_revision;
  text("learning-status", (active ? "Active: Policy Revision #" + active.version_number + " (" + ORIGIN_NAMES[active.origin] + "). " : "No policy recorded yet. ")
    + "Next learning check: " + Math.min(learning.trades_since_cycle, state.learning_cycle_trades) + " / " + state.learning_cycle_trades
    + " closed trades. Self-improving is " + (state.auto_self_improve_enabled ? "on" : "off") + ", "
    + (state.learning_apply_mode === "AUTO_APPLY" ? "applying automatically." : "asking you first."));
  const proposal = list(learning.revisions).find(row => row.status === "PROPOSED");
  $("proposal-banner").hidden = !proposal;
  if (proposal) {
    text("proposal-title", "Proposed revision #" + proposal.version_number);
    text("proposal-diff", describeDiff(proposal.diff));
    text("proposal-lift", holdoutText(proposal.validation));
    $("proposal-approve").onclick = () => learningAction("/api/learning/revisions/" + proposal.id + "/activate",
      "Approve revision #" + proposal.version_number + "?", describeDiff(proposal.diff));
    $("proposal-dismiss").onclick = () => learningAction("/api/learning/revisions/" + proposal.id + "/reject",
      "Dismiss revision #" + proposal.version_number + "?", "It stays in history and is never applied.");
  }
  selected("[data-learn-tab]", "learnTab", learnTab);
  $("learn-buckets").hidden = learnTab !== "buckets";
  $("learn-revisions").hidden = learnTab !== "revisions";
  table("bucket-body", list(learning.buckets), row => [[row.bucket_key.split("|").join(", "), "mono"],
    [row.sample_executed + " / " + row.sample_shadow, "num"], [number(row.shrunk_avg_r, 2, true) + "R", "num " + tone(row.shrunk_avg_r)],
    [bucketName(row.action, row.suppress_until_ts_ms), row.action === "SUPPRESSED" ? "rose-text" : row.action === "PROBE_HALF" ? "amber-text" : ""],
    row.reason, row.action === "NORMAL" ? "" : action("Reset", () => learningAction("/api/learning/buckets/" + encodeURIComponent(row.bucket_key) + "/reset",
      "Reset " + row.bucket_key.split("|").join(", ") + "?", "AUTO goes back to normal size for this setup until the next learning check."))],
    6, "No setups learned yet");
  table("revision-body", list(learning.revisions), row => {
    const revert = row.status !== "ACTIVE" && row.status !== "REJECTED" && row.status !== "PROPOSED"
      ? action("Revert", () => learningAction("/api/learning/revisions/" + row.id + "/activate", "Revert to revision #" + row.version_number + "?",
        "Its weights, minimum score, ATR stop and setup memory replace the current ones.")) : "";
    return [["#" + row.version_number, "mono"], ORIGIN_NAMES[row.origin] ?? row.origin,
      [STATUS_NAMES[row.status] ?? row.status, row.status === "PROPOSED" ? "amber-text" : row.status === "ROLLED_BACK" ? "rose-text" : ""],
      row.origin === "BASELINE" ? "Starting parameters" : describeDiff(row.diff), holdoutText(row.validation),
      [stamp(row.created_ts_ms), "mono"], revert];
  }, 7, "Run a learning check to record the baseline");
}

async function learningAction(path, title, detail) {
  if (!await confirmAction(title, detail, "Confirm")) return;
  try {
    await post(path, {});
    notify("Done");
    await refresh();
  } catch (error) {
    notify(error.message, true);
  }
}

async function runLearningNow() {
  $("learning-run").disabled = true;
  text("learning-message", "Running…");
  try {
    const result = await post("/api/learning/run", {});
    text("learning-message", result.status === "NO_CHANGE" ? "No change: " + (result.reason ?? "nothing passed the holdout check.")
      : result.status === "ACTIVATED" ? "A new revision passed its holdout check and is now active."
      : result.status === "PROPOSED" ? "A new revision passed its holdout check and is waiting for your approval."
      : "Learning is not available on this database yet.");
    await refresh();
  } catch (error) {
    text("learning-message", error.message);
  } finally {
    $("learning-run").disabled = false;
  }
}

function renderGraduation() {
  const grad = snapshot.graduation;
  $("proving-link").hidden = !grad;
  $("graduation-card").hidden = !grad;
  if (!grad) return;
  text("proving-text", "Proving Ground: " + grad.trades + " / " + grad.target_trades + " trades, " + grad.passed_count + "/8 live gates");
  $("proving-meter").value = grad.progress_pct;
  if (activeView !== "journal") return;
  const [label, tone_] = GRAD_STATUS[grad.status] ?? [grad.status, ""];
  text("graduation-status", label);
  $("graduation-status").className = tone_;
  text("graduation-count", grad.trades + " / " + grad.target_trades + " trades" + (grad.min_150_reached ? "" : " (150 minimum)"));
  $("graduation-meter").value = grad.progress_pct;
  const strip = $("quartile-strip");
  if (!grad.quartiles) empty(strip, "Quarter-by-quarter consistency appears after 20 closed trades");
  else strip.replaceChildren(...grad.quartiles.map(q => {
    const cell = el("div", "quartile");
    cell.append(el("strong", "", q.quartile), el("span", "meta mono", "Trades #" + q.first_trade + "–#" + q.last_trade),
      el("span", "num " + tone(q.net_pnl_usd), usd(q.net_pnl_usd, true)),
      el("span", "num", q.avg_net_r == null ? "—" : number(q.avg_net_r, 2, true) + "R"),
      el("span", q.profitable ? "green-text" : "rose-text", q.profitable ? "Profitable" : "Losing"));
    return cell;
  }));
  $("gate-grid").replaceChildren(...grad.gates.map(g => {
    const cell = el("div", "gate");
    const state = g.passed ? ["Passed", "green-text"] : grad.trades < grad.target_trades ? ["Not yet", "amber-text"] : ["Failed", "rose-text"];
    cell.append(el("strong", "", g.label), el("span", state[1], state[0]), el("span", "mono", g.current_text),
      el("span", "meta", "Target: " + g.target_text), el("span", "meta", g.detail));
    return cell;
  }));
}

async function loadAttribution(force = false) {
  if (attribution.busy || (!force && attribution.data && Date.now() - attribution.loadedAt < 60000)) return;
  attribution.busy = true;
  try {
    const response = await fetch("/api/analytics/attribution?scope=" + attribution.scope);
    const body = await response.json();
    if (!response.ok) throw Error(body?.error || "HTTP " + response.status);
    attribution.data = body;
    attribution.loadedAt = Date.now();
    text("attr-message", "");
  } catch (error) {
    text("attr-message", "Couldn't load attribution: " + error.message);
  } finally {
    attribution.busy = false;
    renderAttribution();
  }
}

function renderAttribution() {
  $("attribution-card").hidden = snapshot?.learning === undefined;
  selected("[data-attr-scope]", "attrScope", attribution.scope);
  selected("[data-attr-dim]", "attrDim", attribution.dimension);
  const data = attribution.data;
  if (!data) return;
  const drivers = (node, items, fallback) => {
    if (!items.length) return empty(node, fallback);
    node.replaceChildren(...items.map(item => el("li", "", item.sentence + (item.confidence === "LOW" ? " (low confidence)" : ""))));
  };
  drivers($("attr-helped"), list(data.top_helped), "Nothing stands out yet; needs 5+ trades in a group");
  drivers($("attr-hurt"), list(data.top_hurt), "No leaks stand out yet");
  const diag = data.diagnostics ?? {};
  text("attr-diagnostics", data.overall?.trades ? (diag.stop_outs_evaluated
    ? "Stopped before a 4h reversal: " + percent(diag.stop_hunt_rate_pct) + " of " + diag.stop_outs_evaluated + " stop-outs checked. "
    : "No stop-outs have finished their 4h check yet. ") + "Avg exit efficiency: " + percent(diag.avg_exit_efficiency_pct)
    + ". Trades analysed: " + data.overall.trades + "." : "No closed trades with telemetry yet.");
  const rows = list(data.factors?.[attribution.dimension]?.buckets).slice();
  const {key, ascending} = attribution.sort;
  rows.sort((a, b) => {
    const left = a[key], right = b[key];
    const order = typeof left === "string" ? String(left).localeCompare(String(right)) : (left ?? -Infinity) - (right ?? -Infinity);
    return (ascending ? 1 : -1) * order;
  });
  for (const button of nodes("#attr-sort button")) {
    const cell = button.closest("th");
    if (button.dataset.key === key) cell.setAttribute("aria-sort", ascending ? "ascending" : "descending");
    else cell.removeAttribute("aria-sort");
  }
  table("attr-body", rows, row => [row.bucket, [number(row.trades, 0), "num"], [percent(row.win_rate_pct), "num"],
    [number(row.avg_net_r, 2, true) + "R", "num " + tone(row.avg_net_r)], [number(row.edge_lift_r, 2, true) + "R", "num " + tone(row.edge_lift_r)],
    [number(row.avg_mfe_r, 2, true) + " / " + number(row.avg_mae_r, 2, true) + "R", "num"],
    [row.confidence === "HIGH" ? "High" : row.confidence === "MODERATE" ? "Moderate" : "Low", row.confidence === "LOW" ? "meta" : ""]],
    7, "No trades in this view yet");
}

// Phase 15C: watchdog, storage and the command palette.
const CHECK_NAMES = {QUOTE_FREEZE:"Crypto quotes frozen", HIGH_FILL_DRIFT:"High fill drift", WAL_BLOAT:"Write-ahead log growing",
  DB_GROWTH:"Database or disk size", PROPOSAL_BURST:"Burst of trade ideas", DISCONNECTED_ADAPTER:"Data feed disconnected"};

function bytes(value) {
  if (!Number.isFinite(value)) return "—";
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let size = value, unit = 0;
  while (size >= 1024 && unit < units.length - 1) { size /= 1024; unit++; }
  return (unit ? size.toFixed(size >= 100 ? 0 : size >= 10 ? 1 : 2) : String(size)) + " " + units[unit]
    + (unit ? " (" + new Intl.NumberFormat("en-US").format(value) + " bytes)" : "");
}

function renderWatchdog() {
  const watch = snapshot.watchdog;
  $("watchdog-card").hidden = !watch;
  if (!watch) return;
  const stats = snapshot.storage_stats ?? {};
  text("storage-db", bytes(stats.db_bytes));
  text("storage-wal", bytes(stats.wal_bytes));
  text("storage-disk", bytes(stats.free_disk_bytes));
  text("watchdog-summary", watch.open_count ? watch.open_count + " open" : "All clear");
  $("watchdog-summary").className = watch.open_count ? "amber-text" : "meta";
  table("watchdog-body", list(watch.incidents), row => [CHECK_NAMES[row.check_key] ?? row.check_key,
    [row.severity === "CRITICAL" ? "Critical" : "Warning", row.severity === "CRITICAL" ? "rose-text" : "amber-text"],
    [row.status === "OPEN" ? "Open" : "Resolved", row.status === "OPEN" ? "" : "meta"], row.summary,
    [stamp(row.opened_ts_ms), "mono"], [row.resolved_ts_ms ? stamp(row.resolved_ts_ms) : "—", "mono"]], 6, "No incidents recorded");
}

let palette = {items:[], index:0, mode:null, symbol:null};

function paletteInstruments() {
  const seen = new Map();
  const add = (symbol, market, price, label) => {
    const key = symbol + "|" + market;
    if (!seen.has(key)) seen.set(key, {symbol, market, price, label});
  };
  for (const row of list(snapshot?.equity_tape)) add(row.symbol, "equity_sim", row.price, "Stock / ETF");
  for (const row of list(snapshot?.market_tape?.crypto)) add(row.symbol, row.market_type,
    Number.isFinite(row.bid) && Number.isFinite(row.ask) ? (row.bid + row.ask) / 2 : null, row.market_type === "perp" ? "Perpetual" : "Spot");
  for (const row of list(snapshot?.crypto_movers)) add(row.symbol, "perp", row.price, "Perpetual (mover)");
  return [...seen.values()];
}

function paletteCommands() {
  const go = (view, label) => ({group:"Go to", label:"Go to " + label, run:() => showView(view)});
  return [go("desk", "Desk"), go("proposals", "Proposals"), go("markets", "Markets"), go("journal", "Journal"), go("settings", "Settings"),
    {group:"Action", label:"New Paper Trade (+ New Trade)", run:() => openManualTicket()},
    {group:"Action", label:"Set Price Alert", keep:true, run:() => setPaletteMode("alert")},
    {group:"Action", label:"Change Margin Mode & Leverage", run:() => {
      showView("settings");
      if (!$("settings-margin").disabled) $("settings-margin").click();
      else $("settings-margin").scrollIntoView({block:"center"});
    }},
    {group:"Action", label:"Export Weekly Review (.md)", run:() => $("weekly-review").click()},
    {group:"Action", label:"Toggle UTC / PKT", run:() => savePreferences({zone:preferences.zone === "UTC" ? "PKT" : "UTC"})},
    {group:"Action", label:"Toggle Compact Density", run:() => savePreferences({density:preferences.density === "compact" ? "comfortable" : "compact"})},
    {group:"Action", label:"Flatten All & Pause", run:() => { showView("desk"); $("flatten-all").click(); }},
    ...list(snapshot?.proposals).filter(p => p.status === "PENDING").map(p => ({group:"Trade idea",
      label:p.symbol + " " + p.direction + " idea #" + p.id + " (score " + number(p.composite_score, 0) + ")", run:() => openTicket(p.id)})),
    ...paletteInstruments().map(item => ({group:item.label, label:item.symbol, keep:true, run:() => {
      palette.symbol = item;
      setPaletteMode("symbol");
    }})),
  ];
}

function symbolActions(item) {
  return [{group:item.symbol, label:"Open Trade Ticket", run:() => openManualTicket(item.symbol, item.market)},
    {group:item.symbol, label:"Set Price Alert", run:() => openAlertDialog(item.symbol, item.market, item.price)},
    {group:item.symbol, label:"Filter in Markets", run:() => { marketFilter = item.symbol; $("equity-search").value = ""; showView("markets"); }}];
}

function setPaletteMode(mode) {
  palette.mode = mode;
  $("palette-input").value = "";
  renderPalette();
  $("palette-input").focus();
}

function paletteScore(label, term) {
  const name = lower(label);
  if (!term) return 1;
  if (name.startsWith(term)) return 3;
  if (name.split(/[^a-z0-9]+/).some(word => word.startsWith(term))) return 2.5;
  if (name.includes(term)) return 2;
  let at = 0;
  for (const char of term) {  // Letters in order, like "nwt" for New Paper Trade.
    at = name.indexOf(char, at);
    if (at < 0) return 0;
    at++;
  }
  return 1;
}

function renderPalette() {
  const term = lower($("palette-input").value.trim());
  const source = palette.mode === "symbol" ? symbolActions(palette.symbol)
    : palette.mode === "alert" ? paletteInstruments().map(item => ({group:item.label, label:item.symbol,
      run:() => openAlertDialog(item.symbol, item.market, item.price)}))
    : paletteCommands();
  $("palette-context").hidden = !palette.mode;
  text("palette-context", palette.mode === "symbol" ? palette.symbol.symbol + ": choose an action. Backspace on an empty search goes back."
    : palette.mode === "alert" ? "Set a price alert: choose a symbol." : "");
  palette.items = source.map(item => ({...item, score:paletteScore(item.label, term)})).filter(item => item.score > 0)
    .sort((a, b) => b.score - a.score).slice(0, 40);
  palette.index = Math.min(palette.index, Math.max(0, palette.items.length - 1));
  const listNode = $("palette-list");
  if (!palette.items.length) return listNode.replaceChildren(el("li", "palette-empty meta", "No matches"));
  listNode.replaceChildren(...palette.items.map((item, i) => {
    const row = el("li", "palette-row");
    row.id = "palette-item-" + i;
    row.setAttribute("role", "option");
    row.setAttribute("aria-selected", String(i === palette.index));
    row.append(el("span", "", item.label), el("span", "meta", item.group));
    row.addEventListener("mousemove", () => { if (palette.index !== i) { palette.index = i; highlightPalette(); } });
    row.addEventListener("click", () => choosePalette(i));
    return row;
  }));
  highlightPalette();
}

function highlightPalette() {
  nodes("#palette-list .palette-row").forEach((row, i) => row.setAttribute("aria-selected", String(i === palette.index)));
  $("palette-input").setAttribute("aria-activedescendant", palette.items.length ? "palette-item-" + palette.index : "");
  $("palette-item-" + palette.index)?.scrollIntoView({block:"nearest"});
}

function choosePalette(i) {
  const item = palette.items[i];
  if (!item) return;
  if (!item.keep) $("command-palette").close();
  item.run();
}

function openPalette() {
  if (!snapshot || $("command-palette").open) return;
  if (document.querySelector("dialog[open]")) return;  // Never stack over a ticket or confirmation.
  palette = {items:[], index:0, mode:null, symbol:null};
  $("palette-input").value = "";
  $("command-palette").showModal();
  renderPalette();
  $("palette-input").focus();
}

// Phase 15C: benchmark overlays on the equity chart.
const BENCH = {btc:{label:"BTC", color:"#EAE095", kind:"price"}, spy:{label:"SPY", color:"#38BDF8", kind:"price"},
  shadow_radar:{label:"Raw Radar", color:"#8E8E98", kind:"r"}};
const benchOn = new Set();

function benchmarkLines(points) {
  if (!points.length) return [];
  const first = points[0], last = points.at(-1);
  return [...benchOn].map(key => {
    const raw = list(snapshot.benchmarks?.[key]).filter(p => p.ts_ms >= first.ts_ms && p.ts_ms <= last.ts_ms);
    if (raw.length < 2) return {key, points:[], missing:true};
    const base = raw[0].raw;
    // Rebase to the first desk point in this window so every line starts at the same dollar value.
    return {key, points:raw.map(p => ({ts_ms:p.ts_ms, value:BENCH[key].kind === "price"
      ? first.equity_usd * p.raw / base : first.equity_usd * (1 + .01 * (p.raw - base))}))};
  });
}

function renderBenchLegend(benches, first, last) {
  const meta = $("bench-meta");
  meta.hidden = !benches.length;
  if (!benches.length) return;
  const desk = first.equity_usd ? 100 * (last.equity_usd / first.equity_usd - 1) : null;
  meta.replaceChildren(el("span", "", "Desk " + percent(desk, true)), ...benches.map(bench => {
    const label = BENCH[bench.key].label;
    if (bench.missing) return el("span", "meta", " vs " + label + ": not enough data in this window");
    const end = bench.points.at(-1).value;
    const span = el("span", "", " vs " + label + " " + percent(100 * (end / first.equity_usd - 1), true));
    span.style.color = BENCH[bench.key].color;
    return span;
  }));
}

function renderChart() {
  const root = $("equity-chart");
  const source = list(snapshot.equity_curve);
  const cutoff = curveRange === "ALL" ? -Infinity : snapshot.server_ts_ms - (curveRange === "7D" ? 7 * DAY : DAY);
  const points = source.filter(p => Number.isFinite(p.ts_ms) && Number.isFinite(p.equity_usd) && p.ts_ms >= cutoff);
  const starting = snapshot.account?.starting_balance_usd;
  const viewWidth = root.clientWidth;
  const openCount = list(snapshot.open_positions).length;
  const prior = source.findLast(p => Number.isFinite(p.equity_usd) && p.ts_ms < cutoff);
  const benches = benchmarkLines(points);
  const signature = JSON.stringify([curveRange, preferences.zone, starting, viewWidth, openCount, prior, points, benches]);
  if (signature === chartSignature) return;
  chartSignature = signature;
  if (!points.length) {
    text("trajectory-value", curveRange + ": —");
    $("trajectory-value").className = "trajectory-value";
    text("curve-meta", "");
    return empty(root, "No equity samples in this window");
  }
  const values = [...points.map(p => p.equity_usd), ...benches.flatMap(line => line.points.map(p => p.value))];
  const low = Math.min(...values), high = Math.max(...values);
  const [first, last] = [points[0], points.at(-1)];
  const base = (prior ?? first).equity_usd;
  const change = last.equity_usd - base;
  const changePct = base ? percent(100 * change / base,true) : "—";
  text("trajectory-value", curveRange + ": " + usd(change,true) + " (" + changePct + ")");
  $("trajectory-value").className = "trajectory-value " + tone(change);
  renderBenchLegend(benches, first, last);
  text("curve-meta", [
    low === high ? "Flat across window" : "",
    openCount + " open " + (openCount === 1 ? "position" : "positions"),
    points.length + " ledger " + (points.length === 1 ? "point" : "points"),
  ].filter(Boolean).join(" · "));
  const w = Math.max(240,viewWidth), h = 205, left = 4, right = w-81, top = 13, bottom = 189;
  const width = right-left, height = bottom-top;
  const x = p => first.ts_ms === last.ts_ms ? left + width/2 : left + width*(p.ts_ms-first.ts_ms)/(last.ts_ms-first.ts_ms);
  const validStarting = Number.isFinite(starting) && starting > 0;
  const band = Math.max(1, Math.abs(low) * .015);
  const domainLow = validStarting ? Math.min(low, starting * .985) : low - band;
  const domainHigh = validStarting ? Math.max(high, starting * 1.015) : high + band;
  const yPrice = value => bottom - height * (value-domainLow) / (domainHigh-domainLow);
  const y = p => yPrice(p.equity_usd);
  const svg = svgNode("svg", {viewBox:"0 0 " + w + " " + h, preserveAspectRatio:"none", tabindex:"0",
    "data-domain-low":domainLow, "data-domain-high":domainHigh,
    "aria-label":"Equity chart. Use the left and right arrow keys to inspect ledger points."});
  const defs = svgNode("defs");
  const gradient = svgNode("linearGradient",{id:"equity-fill", x1:"0%", y1:"0%", x2:"0%", y2:"100%"});
  gradient.append(svgNode("stop",{offset:"0%","stop-color":"#b18cfe","stop-opacity":".17"}),
    svgNode("stop",{offset:"100%","stop-color":"#b18cfe","stop-opacity":"0"}));
  const grid = svgNode("pattern", {id:"equity-grid",width:21,height:21,patternUnits:"userSpaceOnUse"});
  grid.append(svgNode("path", {d:"M 8 10.5 h 5 M 10.5 8 v 5",stroke:"#6e637f","stroke-opacity":".33",fill:"none"}));
  defs.append(gradient,grid);
  svg.append(defs,svgNode("rect",{x:left,y:top,width,height,fill:"url(#equity-grid)"}));
  for (const value of [domainHigh,domainLow]) {
    svg.append(svgNode("text",{x:w-1,y:yPrice(value)+4,"text-anchor":"end"},usd(value)));
  }
  if (validStarting) {
    const ref = yPrice(starting);
    svg.append(svgNode("line",{x1:left,x2:right,y1:ref,y2:ref,class:"chart-reference","data-starting-balance":starting}));
    svg.append(svgNode("text",{x:w-1,y:ref+4,"text-anchor":"end",class:"chart-reference-label"},usd(starting)));
  }
  for (const bench of benches) {
    const path = bench.points.filter(p => p.ts_ms >= first.ts_ms && p.ts_ms <= last.ts_ms)
      .map(p => x(p) + " " + yPrice(p.value)).join(" L");
    if (path) svg.append(svgNode("path", {d:"M" + path, fill:"none", stroke:BENCH[bench.key].color, "stroke-width":1.2,
      "stroke-dasharray":"5 4", opacity:.9, "vector-effect":"non-scaling-stroke", class:"bench-line"}));
  }
  const line = points.map(p => x(p) + " " + y(p)).join(" L");
  if (points.length > 1) svg.append(
    svgNode("path",{d:"M"+line+" L"+x(last)+" "+bottom+" L"+x(first)+" "+bottom+" Z",fill:"url(#equity-fill)"}),
    svgNode("path",{d:"M"+line,class:"chart-line"}));
  const clusters = [];
  const pixelScale = viewWidth / w;
  for (const point of points) {
    if (!["OPEN","CLOSE","PARTIAL_CLOSE","FUNDING"].includes(point.event_type)) continue;
    const group = clusters.at(-1);
    if (group && (x(point) - x(group[0])) * pixelScale <= 6) group.push(point);
    else clusters.push([point]);
  }
  for (const group of clusters) {
    const anchor = group[0];
    const mark = svgNode("circle",{cx:x(anchor),cy:y(anchor),r:group.length > 1 ? 4.5 : 3.2,
      fill:"#141417",stroke:"#b18cfe",class:"chart-event"});
    mark.append(svgNode("title",{},group.map(p => p.event_type + " · " + stamp(p.ts_ms)).join("\n")));
    svg.append(mark);
  }
  svg.append(svgNode("circle",{cx:x(last),cy:y(last),r:3.7,fill:"#b18cfe","aria-hidden":"true"}));
  const cross = svgNode("line",{y1:top,y2:bottom,class:"chart-cross",visibility:"hidden"});
  const dot = svgNode("circle",{r:4,fill:"#c4b5fd",visibility:"hidden"});
  svg.append(cross,dot);
  const tip = el("div","chart-tip");
  tip.hidden = true;
  let index = points.length-1;
  function move(next) {
    index = Math.max(0, Math.min(points.length-1, next));
    const p = points[index];
    const pos = x(p);
    cross.setAttribute("x1",pos); cross.setAttribute("x2",pos);
    cross.setAttribute("visibility","visible");
    dot.setAttribute("cx",pos); dot.setAttribute("cy",y(p)); dot.setAttribute("visibility","visible");
    tip.replaceChildren(el("strong","",stamp(p.ts_ms)), el("span","","Equity " + usd(p.equity_usd)),
      el("span","","Drawdown " + percent(p.drawdown_pct)),
      ...benches.map(bench => {
        const at = bench.points.findLast(point => point.ts_ms <= p.ts_ms);
        return el("span", "", BENCH[bench.key].label + " " + (at ? usd(at.value) + " (Desk " + usd(p.equity_usd - at.value, true) + ")"
          : "no data yet"));
      }));
    tip.hidden = false;
    const [rootWidth, tipWidth] = [root.clientWidth, tip.offsetWidth];
    const pixel = pos / w * rootWidth;
    tip.style.left = Math.max(0, Math.min(rootWidth - tipWidth, pixel + (pixel > rootWidth*.62 ? -tipWidth-9 : 9))) + "px";
  }
  function hide() { tip.hidden=true; cross.setAttribute("visibility","hidden"); dot.setAttribute("visibility","hidden"); }
  svg.addEventListener("pointermove", event => {
    const rect = svg.getBoundingClientRect();
    const px = (event.clientX-rect.left)/rect.width*w;
    const nearest = points.reduce((best,p,i) => Math.abs(x(p)-px) < Math.abs(x(points[best])-px) ? i : best, 0);
    move(nearest);
  });
  svg.addEventListener("pointerleave", hide);
  svg.addEventListener("blur", hide);
  svg.addEventListener("focus", () => move(index));
  svg.addEventListener("keydown", event => {
    if (event.key === "ArrowLeft" || event.key === "ArrowRight") {
      event.preventDefault();
      move(index + (event.key === "ArrowLeft" ? -1 : 1));
    }
  });
  root.replaceChildren(svg,tip);
}

let proposalView = "PENDING";
let proposalFilter = "all";
let visiblePending = [];
let bulkInFlight = false;
const proposalCards = new Map();
const priorityCards = new Map();
const proposalRequests = new Set();
let ticketId = null;
let manualOrder = null;
let manageDraft = null;
let ticketMargin = { leverage: 1, margin_mode: "CROSS" };
let ticketSizing = "RISK_PCT";
let marginContext = null;
let marginBusy = false;

function findProposal(id) {
  return list(snapshot?.proposals).find(p => p.id === id);
}

function proposalAvailable(p) {
  return p?.status === "PENDING" && p.expires_ts_ms > serverNow();
}

function matchesProposal(p) {
  const term = lower($("proposal-search").value.trim());
  const filters = {
    all: true, gap: p.gap_warning,
    catalyst: p.trigger_type === "CATALYST" || p.trigger_type === "CONFLUENCE",
    mover: p.trigger_type === "MOVER", crypto: p.asset_class === "crypto",
    equity: p.asset_class === "equity" || p.market_type === "equity_sim",
  };
  if (/^#\d+$/.test(term)) return filters[proposalFilter] && p.id === Number(term.slice(1));
  return filters[proposalFilter] && lower(p.symbol + " " + (p.headline ?? "")).includes(term);
}

function renderProposals() {
  const all = list(snapshot.proposals);
  const pending = all.filter(p => p.status === "PENDING");
  const historyRows = all.filter(p => p.status !== "PENDING");
  const mark = $("proposal-sort").value;
  const compare = {
    score: (a,b) => b.composite_score - a.composite_score,
    expiry: (a,b) => a.expires_ts_ms - b.expires_ts_ms,
    newest: (a,b) => b.created_ts_ms - a.created_ts_ms,
  }[mark];
  const rows = (proposalView === "PENDING" ? pending : historyRows).filter(matchesProposal)
    .sort((a,b) => compare(a,b) || b.id - a.id);
  visiblePending = proposalView === "PENDING" ? rows.filter(proposalAvailable).map(p => p.id) : [];
  text("pending-count", pending.length);
  text("history-count", historyRows.length);
  text("proposal-count", rows.length + " shown · " + (proposalView === "PENDING" ? pending.length + " pending" : "recent decisions"));
  $("bulk-reject").hidden = !visiblePending.length;
  $("bulk-reject").disabled = bulkInFlight;
  text("bulk-reject", "Reject filtered (" + visiblePending.length + ")");
  mountProposals($("proposal-grid"), rows, proposalCards, "No proposals match this view");
  tick();
}

function mountProposals(root, rows, cache, emptyLabel) {
  // Keep focused buttons mounted when the live ranking changes.
  if (root.contains(document.activeElement)) {
    for (const card of root.querySelectorAll(".proposal-row")) {
      cache.get(Number(card.dataset.id))?.update();
    }
    return;
  }
  const displays = rows.map(p => {
    let view = cache.get(p.id);
    if (!view || (p.status === "PENDING") !== view.editable) {
      view = buildProposal(p, cache === priorityCards);
      cache.set(p.id, view);
    }
    view.update();
    return view.card;
  });
  for (const id of cache.keys()) if (!findProposal(id)) cache.delete(id);
  if (!displays.length) empty(root, emptyLabel);
  else if (root.children.length !== displays.length || displays.some((card,i) => root.children[i] !== card)) {
    root.replaceChildren(...displays);
  }
}

function bracketMath(p, stop=p.stop_loss, target=p.take_profit) {
  const sign=p.direction==="SHORT" ? -1 : 1;
  const risk=sign*(p.ref_price-stop);
  const reward=sign*(target-p.ref_price);
  return {risk,reward,ratio:risk>0&&reward>0 ? reward/risk : null};
}

function renderLadder(root,p,stop=p.stop_loss,target=p.take_profit) {
  const {ratio}=bracketMath(p,stop,target);
  const values=[["Entry ref",price(p.ref_price)],["Stop loss",price(stop)],["Take profit",price(target)],
    ["R:R",Number.isFinite(ratio) ? number(ratio)+":1" : "—"]];
  root.replaceChildren(...values.map(([label,value])=>{
    const item=el("div","");
    item.append(el("small","",label),el("strong","mono",value));
    return item;
  }));
}

function buildProposal(p, preview) {
  const card = el("article", "proposal-row");
  card.dataset.id = p.id;
  card.dataset.status = p.status;
  const editable = p.status === "PENDING";
  const symbol = el("span","row-symbol");
  const name = el("span");
  const side = el("small");
  side.append(el("span",p.direction === "LONG" ? "green-text" : "rose-text",p.direction),
    document.createTextNode(p.trigger_type ? " · " + ideaName(p.trigger_type) : ""));
  name.append(el("strong","",p.symbol),side);
  symbol.append(el("span","symbol-chip",p.symbol.replace(/USDT$/,"").slice(0,5)),name);
  const context = el("span","row-context");
  const story = p.headline ? safeLink(p.headline_url,p.headline,"row-headline") : el("span","row-drivers");
  if (p.headline) story.title = p.headline;
  const gap = el("span","row-gap");
  const secBadge = badge("", "sec-item");
  const riskBadge = badge("Event Risk", "event-risk");
  const autoLine = el("small","meta row-auto");
  context.append(story,gap,secBadge,riskBadge,autoLine);
  const conviction = el("span","conviction");
  const dots = Array.from({length:5},()=>el("i"));
  dots.forEach(dot => dot.setAttribute("aria-hidden","true"));
  const score = el("b"), scoreValueLabel = el("span","score-value");
  score.append(scoreValueLabel,el("span","score-denominator"," / 100"));
  conviction.append(...dots,score);
  const bracket = el("span","row-bracket");
  const prices = el("span"), ratio = el("small");
  bracket.append(prices,ratio);
  const end = el("span","row-end"), when = el("span","row-expiry");
  end.append(when);
  const buttons = [];
  if (editable) {
    card.tabIndex = 0;
    card.setAttribute("aria-label","Open " + p.symbol + " order ticket");
    const open = () => openTicket(p.id);
    card.addEventListener("click",event=>{ if (!event.target.closest("a,button")) open(); });
    card.addEventListener("keydown",event=>{
      if (event.target === card && ["Enter"," "].includes(event.key)) {
        event.preventDefault();
        open();
      }
    });
    if (!preview) {
      const dismiss = action("×",async () => {
        if (await confirmAction("Reject paper proposal?", "#" + p.id + " " + p.symbol, "Reject", true)) {
          await decideProposal(p.id,"reject",{});
        }
      },"circle-action dismiss-row");
      dismiss.setAttribute("aria-label", "Dismiss " + p.symbol);
      dismiss.title = "Dismiss";
      buttons.push(dismiss);
    }
    const ticket = action("›",open,"circle-action ticket-open");
    ticket.setAttribute("aria-label","Open " + p.symbol + " order ticket");
    buttons.push(ticket);
    end.append(...buttons);
  }
  card.append(symbol,context,conviction,bracket,end);

  function update() {
    const current = findProposal(p.id);
    const unavailable = !proposalAvailable(current) || proposalRequests.has(p.id) || bulkInFlight;
    buttons.forEach(button=>{ button.disabled = unavailable; });
    if (!current) return;
    card.dataset.status = current.status;
    gap.hidden = !current.gap_warning;
    gap.textContent = "GAP " + percent(current.gap_pct,true);
    secBadge.hidden = !current.sec_item_codes;
    secBadge.textContent = "SEC 8-K · " + (current.sec_item_codes ?? "").replaceAll(",",", ");
    secBadge.title = secBadge.textContent;
    riskBadge.hidden = !current.event_risk_warning;
    const scoreValue = current.composite_score;
    dots.forEach((dot,i)=>dot.classList.toggle("filled",i < Math.ceil(scoreValue / 20)));
    scoreValueLabel.textContent = number(scoreValue,0);
    conviction.title = "Composite score " + number(scoreValue,1) + " / 100";
    const components = [["Tech",current.technical_score],["Macro",current.macro_score],["Cat",current.catalyst_score]];
    if (!p.headline) story.textContent = components.filter(([,value])=>Number.isFinite(value)&&value>0)
      .map(([label,value])=>label+" "+number(value,Number.isInteger(value)?0:1)).join(" · ") || "—";
    prices.textContent = price(current.ref_price) + " → " + price(current.stop_loss) + " / " + price(current.take_profit);
    bracket.title = "Entry reference " + price(current.ref_price) + " · Stop loss " + price(current.stop_loss) +
      " · Take profit " + price(current.take_profit);
    const decided = current.auto_decision;
    autoLine.hidden = !decided;
    if (decided) {
      autoLine.textContent = "AUTO " + lower(autoOutcome[decided.outcome] ?? decided.outcome) + ": " + decided.text
        + (decided.position_id ? ", position #" + decided.position_id : "");
      autoLine.className = "meta row-auto " + (autoOutcomeTone[decided.outcome] ?? "");
    }
    const rr = bracketMath(current).ratio;
    ratio.textContent = Number.isFinite(rr) ? number(rr,1) + "R" : "—";
    if (current.status === "PENDING") when.dataset.expires = current.expires_ts_ms;
    else {
      delete when.dataset.expires;
      when.textContent = current.status;
      when.title = [stamp(current.decided_ts_ms ?? current.created_ts_ms),current.execution_origin,
        current.position_id ? "Position #" + current.position_id : "", current.decision_note].filter(Boolean).join(" · ");
    }
  }
  return {card,update,editable};
}

function reportProposalOutcomes(proposals) {
  for (const [id, pending] of pendingOutcomes) {
    const row = proposals.find(proposal => proposal.id === id);
    if (!row && Date.now() - pending.addedAt > 300000) pendingOutcomes.delete(id);
    if (row?.status === "EXECUTED") {
      pendingOutcomes.delete(id);
      notify("Proposal #" + id + " (" + row.symbol + ") executed · Position #" + row.position_id);
    } else if (row?.status === "FAILED" || row?.status === "EXPIRED") {
      pendingOutcomes.delete(id);
      notify("Proposal #" + id + " (" + row.symbol + ") " + lower(row.status) + " · " +
        (row.decision_note || "see audit log"), true);
    }
  }
}

async function decideProposal(id, decision, payload) {
  const p = findProposal(id);
  if (!proposalAvailable(p) || proposalRequests.has(id) || bulkInFlight
      || (decision==="approve" && snapshot.settings?.execution_mode==="PAUSED")) return false;
  proposalRequests.add(id);
  renderView();
  try {
    await post("/api/proposals/" + id + "/" + decision, payload);
    notify("Proposal #" + id + (decision === "approve" ? " queued for paper execution" : " rejected"));
    if (decision === "approve") {
      pendingOutcomes.set(id, { symbol: p.symbol, direction: p.direction, addedAt: Date.now() });
      reportProposalOutcomes(list(snapshot.proposals));
    }
    await refresh();
    return true;
  } catch (error) {
    notify("Proposal action failed · " + error.message, true);
    if (ticketId===id) $("ticket-message").dataset.error=error.message;
    return false;
  } finally { proposalRequests.delete(id); renderView(); }
}

function openTicket(id) {
  const p=findProposal(id);
  if (!proposalAvailable(p)) return;
  ticketId=id;
  manualOrder=null;
  $("manual-ticket-fields").hidden=$("manual-trail-row").hidden=$("manual-trail").disabled=true;
  $("ticket-reject").hidden=$("ticket-story").hidden=false;
  ticketMargin = p.market_type === "perp" ? defaultMargin() : { leverage:1, margin_mode:"CROSS" };
  text("ticket-title",p.symbol+" · "+p.direction);
  text("ticket-meta","Order ticket #"+id+" · "+ideaName(p.trigger_type));
  $("ticket-risk").value=p.suggested_risk_pct ?? "";
  $("ticket-margin-amount").value = "";
  updateTicketSizing("RISK_PCT");
  $("ticket-stop").value=p.stop_loss ?? "";
  $("ticket-target").value=p.take_profit ?? "";
  $("ticket-note").value="";
  resetEntryTerms();
  delete $("ticket-message").dataset.error;
  const story=$("ticket-story");
  story.replaceChildren();
  if (p.headline) story.append(safeLink(p.headline_url,p.headline,"headline"));
  if (p.rationale) story.append(el("p","meta",p.rationale));
  if (p.gap_warning) story.append(el("p","gap-banner","Gap extension warning · "+percent(p.gap_pct,true)));
  renderTicketIndicators(p);
  const flags = [];
  if (p.sec_item_codes) flags.push(badge("SEC 8-K · " + p.sec_item_codes.replaceAll(",",", "), "sec-item"));
  if (p.event_risk_warning) flags.push(badge("Event Risk", "event-risk"));
  $("ticket-catalyst-badges").hidden = !flags.length;
  $("ticket-catalyst-badges").replaceChildren(...flags);
  let verdict;
  if (p.ai_verdict_json) {
    try { verdict = JSON.parse(p.ai_verdict_json); } catch { /* Ignore a malformed historic field. */ }
  }
  $("ticket-ai").hidden = !verdict;
  if (verdict) {
    text("ticket-ai-thesis",verdict.thesis);
    const risk = lower(verdict.priced_in_risk);
    text("ticket-ai-risk",risk.charAt(0).toUpperCase() + risk.slice(1));
    text("ticket-ai-score",number(verdict.materiality_score,0) + " / 100");
  }
  $("order-ticket").showModal();
  renderTicket();
}

function openManualTicket(symbol="", market="perp") {
  if (!snapshot) return notify("Waiting for paper desk data",true);
  ticketId = null;
  manualOrder = {symbol,market,direction:"LONG",quote:null,lastLookup:0,busy:false,loading:false};
  ticketMargin = {leverage:1,margin_mode:"CROSS"};
  text("ticket-title","New Paper Trade");
  text("ticket-meta","Discretionary order");
  $("manual-ticket-fields").hidden=$("manual-trail-row").hidden=$("manual-trail").disabled=false;
  $("manual-symbol").value=symbol;
  $("manual-market").value=market;
  for (const id of ["ticket-story","ticket-ai","ticket-catalyst-badges","ticket-indicators","ticket-reject"]) $(id).hidden=true;
  $("ticket-form").reset();
  resetEntryTerms();
  $("ticket-risk").value=Math.min(1,snapshot.paper_limits?.max_risk_pct ?? 1);
  updateTicketSizing("RISK_PCT");
  updateManualInstrument();
  $("order-ticket").showModal();
  $("manual-symbol").focus();
  if (symbol) fetchTicketPrice();
}

function updateManualInstrument() {
  if (!manualOrder) return;
  const market = $("manual-market").value;
  const symbol = $("manual-symbol").value.trim().toUpperCase();
  if (manualOrder.market !== market) ticketMargin = {leverage:1,margin_mode:"CROSS"};
  if (manualOrder.market !== market || manualOrder.symbol !== symbol) {
    manualOrder = {...manualOrder,market,symbol,quote:null,loading:false,lastLookup:0};
  }
  if (market === "spot") manualOrder.direction="LONG";
  selected("[data-manual-direction]","manualDirection",manualOrder.direction);
  document.querySelector('[data-manual-direction="SHORT"]').disabled=market==="spot";
  const suggestions = market === "equity_sim" ? list(snapshot.equity_tape).map(row=>row.symbol) :
    [...list(snapshot.market_tape?.crypto).filter(row=>row.market_type===market).map(row=>row.symbol),
      ...(market==="perp" ? list(snapshot.crypto_movers).map(row=>row.symbol) : [])];
  $("manual-symbols").replaceChildren(...[...new Set(suggestions)].map(symbol=>{
    const opt=el("option");
    opt.value=symbol;
    return opt;
  }));
  delete $("ticket-message").dataset.error;
  renderTicket();
}

// Phase 17: execution realism strip (book slippage, second-venue price, exchange precision).
let ticketRealism = {key:null, data:null, loadedAt:0, loading:false};

async function loadRealism(symbol, market) {
  const key = symbol + "|" + market;
  if (ticketRealism.loading || (ticketRealism.key === key && Date.now() - ticketRealism.loadedAt < 10000)) return;
  ticketRealism = {...ticketRealism, key, loading:true};
  try {
    const response = await fetch("/api/quote?" + new URLSearchParams({symbol, market_type:market}),
      {cache:"no-store", signal:AbortSignal.timeout(6500)});
    const body = await response.json();
    ticketRealism = {key, data:response.ok ? body : null, loadedAt:Date.now(), loading:false};
  } catch {
    ticketRealism = {key, data:null, loadedAt:Date.now(), loading:false};
  }
  if ($("order-ticket").open) renderTicket();
}

function walkBook(levels, qty) {
  let left = qty, cost = 0;
  for (const [priceLevel, size] of levels) {
    const take = Math.min(left, size);
    cost += take * priceLevel;
    left -= take;
    if (left <= 1e-12) return cost / qty;
  }
  return null;
}

function renderRealism(p, estimate, manual) {
  const strip = $("ticket-realism");
  const crypto = p && (p.market_type === "perp" || p.market_type === "spot");
  strip.hidden = !crypto;
  if (!crypto) return;
  const data = manual?.quote?.limits ? manual.quote : (ticketRealism.key === p.symbol + "|" + p.market_type ? ticketRealism.data : null);
  if (!manual?.quote?.limits) loadRealism(p.symbol, p.market_type);
  if (!data?.limits) {
    strip.hidden = true;
    return;
  }
  const depth = data.depth_preview, sanity = data.sanity, limits = data.limits;
  const buy = p.direction !== "SHORT";
  let slippage = null;
  if (depth?.asks && Number.isFinite(estimate.qty) && estimate.qty > 0) {
    const levels = buy ? depth.asks : depth.bids;
    const vwap = walkBook(levels, estimate.qty);
    const top = levels[0]?.[0];
    slippage = vwap && top ? (buy ? 1 : -1) * (vwap - top) / top * 10000 : Infinity;
  }
  const tooDeep = slippage !== null && slippage > limits.max_depth_slippage_bps;
  text("realism-slippage", slippage === null ? "Est. book slippage: N/A" : !Number.isFinite(slippage)
    ? "Est. book slippage: order is larger than the 20-level book" : "Est. book slippage: ~" + number(slippage, 1) + " bps"
    + (tooDeep ? " (over your " + number(limits.max_depth_slippage_bps, 0) + " bps limit)" : ""));
  $("realism-slippage").classList.toggle("rose-text", tooDeep || (slippage !== null && !Number.isFinite(slippage)));
  const diverged = sanity?.status === "DIVERGED";
  text("realism-sanity", !sanity || sanity.status === "UNAVAILABLE" ? "Price cross-check: N/A (no second venue lists it)"
    : "Price cross-check: " + (diverged ? "Diverged " : "OK (") + percent(sanity.divergence_pct, false)
      + " vs " + sanity.secondary_venue + (diverged ? ", entry will be blocked" : ")"));
  $("realism-sanity").classList.toggle("rose-text", diverged);
  const below = depth?.min_notional && Number.isFinite(estimate.notional) && estimate.notional < depth.min_notional;
  text("realism-precision", depth?.step_size ? "Exchange precision: step " + depth.step_size + ", min $"
    + number(depth.min_notional, 2) + (below ? " (this order is below the exchange minimum)" : "") : "Exchange precision: not cached yet");
  $("realism-precision").classList.toggle("amber-text", Boolean(below));
}

async function fetchTicketPrice(interactive=true) {
  const draft=manualOrder;
  if (!draft?.symbol || draft.loading || draft.busy) return;
  draft.loading=true;
  draft.lastLookup=Date.now();
  if (interactive) delete $("ticket-message").dataset.error;
  renderTicket();
  try {
    const query=new URLSearchParams({symbol:draft.symbol,market_type:draft.market});
    const response=await fetch("/api/quote?" + query,{cache:"no-store",signal:AbortSignal.timeout(6500)});
    const result=await response.json();
    if (!response.ok) throw new Error(result.error || "Quote lookup failed");
    if (manualOrder===draft) draft.quote=result;
  } catch(error) {
    if (interactive && manualOrder===draft) $("ticket-message").dataset.error=error.message;
  } finally {
    draft.loading=false;
    if (manualOrder===draft) renderTicket();
  }
}

function manualTicketQuote() {
  const draft=manualOrder;
  if (!draft?.quote) return null;
  const quote=draft.quote;
  const now=serverNow();
  if (draft.market==="equity_sim") {
    const tableQuote=ticketQuote({symbol:draft.symbol,market_type:draft.market},now,3000);
    if (tableQuote && tableQuote.received_ts_ms>=quote.received_ts_ms) return {...tableQuote,market_state:"OPEN"};
    return now-quote.received_ts_ms<=360000 && now-quote.source_ts_ms<=1200000 ?
      {...quote,label:"DELAYED EQUITY"} : null;
  }
  const maxAge=snapshot.paper_limits?.max_quote_age_ms ?? 3000;
  const live=ticketQuote({symbol:draft.symbol,market_type:draft.market,venue:"binance"},now,maxAge);
  if (live?.label==="LIVE BBO" && live.received_ts_ms>=quote.received_ts_ms) return live;
  return now-quote.received_ts_ms<=maxAge && (quote.source_ts_ms==null || now-quote.source_ts_ms<=maxAge)
    ? {...quote,label:"LIVE BBO"} : null;
}

function updateTicketSizing(mode) {
  ticketSizing = mode;
  const byMargin = mode === "MARGIN_USD";
  selected("[data-sizing]", "sizing", mode);
  $("ticket-risk-field").hidden = $("ticket-risk").disabled = byMargin;
  $("ticket-margin-field").hidden = $("ticket-margin-amount").disabled = !byMargin;
  text("ticket-sizing-help", byMargin ?
    "Trade size starts at margin × leverage. Check the estimated loss at your stop before approving." :
    "Trade size is anchored to your Risk % stop loss. Higher leverage lowers the margin locked up.");
  delete $("ticket-message").dataset.error;
}

function ticketPayload() {
  const sizing = ticketSizing === "MARGIN_USD" ? {margin_usd:$("ticket-margin-amount").valueAsNumber}
    : {risk_pct:$("ticket-risk").valueAsNumber};
  return {...sizing, stop_loss:$("ticket-stop").valueAsNumber,
    take_profit:$("ticket-target").valueAsNumber,note:$("ticket-note").value.trim(), ...ticketMargin};
}

function ticketQuote(p, now, maxAge) {
  const synthetic = (row, label, halfBps) => ({
    bid: row.price * (1 - halfBps / 10000), ask: row.price * (1 + halfBps / 10000),
    received_ts_ms: row.received_ts_ms, label,
  });
  if (p.market_type === "equity_sim") {
    const row = list(snapshot.equity_tape).find(quote => quote.symbol === p.symbol);
    if (row && row.market_state !== "CLOSED" && now >= row.received_ts_ms && now - row.received_ts_ms <= 360000 &&
        now >= row.source_ts_ms && now - row.source_ts_ms <= 1200000) return synthetic(row, "DELAYED", 3);
    return null;
  }
  const quote = list(snapshot.market_tape?.crypto).find(item =>
    item.symbol === p.symbol && item.market_type === p.market_type && item.venue === p.venue);
  if (quote && now >= quote.received_ts_ms && now - quote.received_ts_ms <= maxAge &&
      (quote.source_ts_ms == null || (now - quote.source_ts_ms >= -500 && now - quote.source_ts_ms <= maxAge))) {
    return { ...quote, label: quote.is_delayed ? "DELAYED" : "LIVE BBO" };
  }
  const mover = p.market_type === "perp" && (snapshot.proposal_mover_quotes ?? list(snapshot.crypto_movers)).find(row =>
    row.symbol === p.symbol && now >= row.received_ts_ms && now - row.received_ts_ms <= 120000);
  return mover ? synthetic(mover, "MOVER 60s REST", 2) : null;
}

function ticketEstimate(p, payload, quote, limits, open, equity) {
  const sign = p.direction === "SHORT" ? -1 : 1;
  const slip = limits.slippage_bps / 10000;
  const fee = limits.taker_fee_bps?.[p.market_type] / 10000;
  const touch = sign === 1 ? quote.ask : quote.bid;
  const opposite = sign === 1 ? quote.bid : quote.ask;
  const entry = touch * (1 + sign * slip);
  const stopFill = payload.stop_loss * (1 - sign * slip);
  const targetFill = payload.take_profit * (1 - sign * slip);
  const outside = sign * (opposite - payload.stop_loss) <= 0 || sign * (payload.take_profit - entry) <= 0;
  if (outside || !(equity > 0)) return { outside };
  const stopFees = fee * (entry + stopFill);
  const loss = sign * (entry - stopFill) + stopFees;
  const gain = sign * (targetFill - entry) - fee * (entry + targetFill);
  const multiple = payload.leverage ?? 1;
  const reserved = marginReserved(open);
  const headroom = equity * limits.max_portfolio_notional_x - reserved;
  const liquidate = opposite * (1 - sign * slip);
  const entryLoss = sign * (entry - liquidate) + fee * (entry + liquidate);
  const unitReserve = entry / multiple + fee * entry + limits.max_portfolio_notional_x * entryLoss;
  const depth = sign === 1 ? quote.ask_size : quote.bid_size;
  const maxRisk = Math.min(payload.risk_pct ?? limits.max_risk_pct, limits.max_risk_pct);
  const requestedMargin = payload.margin_usd;
  const riskLimit = ["Your " + maxRisk + "% risk limit", equity * maxRisk / 100 / loss];
  const candidates = [
    riskLimit,
    ...(requestedMargin == null ? [] : [["Margin you chose", requestedMargin * multiple / entry]]),
    ["Max position limit", equity * limits.max_position_notional_x * multiple / entry],
    ["Available margin", headroom / unitReserve],
    ["Order-book depth", Number.isFinite(depth) ? depth : 1e12],
  ];
  const [binding, qty] = candidates.reduce((best, candidate) => candidate[1] < best[1] ? candidate : best);
  if (!Number.isFinite(qty) || qty <= 0) return { noQuantity: true };
  const margin = qty * entry / multiple;
  const collateral = payload.margin_mode === "ISOLATED" ? margin : Math.max(margin, equity - reserved);
  const liquidation = multiple > 1 ? Math.max(1e-9, entry - sign *
    (collateral / qty - entry * limits.maintenance_margin_rate)) : null;
  return { binding, qty, margin, liquidation, notional: qty * entry, loss: qty * loss, gain: qty * gain,
    fees: qty * stopFees, ratio: gain / loss,
    liquidationBeforeEntry: liquidation !== null && sign * ((quote.mark_price ?? opposite) - liquidation) <= 0,
    stopBeyondLiquidation: liquidation !== null && sign * (payload.stop_loss - liquidation) <= 0 };
}

// Phase 14C: pure-SVG candles with live bracket lines. No chart library.
const CHART_COLORS = {up:"#6EE7A0", down:"#F47174", ema:"#B18CFE", entry:"#F4F4F6", target:"#6EE7A0",
  stop:"#F47174", liq:"#EAE095", trigger:"#B18CFE", tp1:"#A8DDBB", grid:"#1E1E24", text:"#8E8E98"};
const CHART_OUTLIER = 0.25;
const chartData = new Map();
const chartView = {ticket:{interval:"15m", key:"", levels:[]}, manage:{interval:"15m", key:"", levels:[]}};

function chartKey(symbol, market, interval) {
  return symbol + "|" + market + "|" + interval;
}

function loadCandles(symbol, market, interval) {
  const key = chartKey(symbol, market, interval);
  const known = chartData.get(key);
  if (known && (known.loading || Date.now() - known.at < 60000)) return known;
  const entry = {loading:true, at:Date.now(), candles:null, positioning:known?.positioning ?? null};
  chartData.set(key, entry);
  const query = new URLSearchParams({symbol, market_type:market, interval});
  fetch("/api/candles?" + query).then(r => r.json()).then(body => {
    entry.candles = body;
  }).catch(() => { entry.candles = {available:false, reason:"Chart data unavailable."}; })
    .finally(() => { entry.loading = false; refreshCharts(); });
  if (market === "perp") {
    fetch("/api/positioning?" + new URLSearchParams({symbol})).then(r => r.json())
      .then(body => { entry.positioning = body; }).catch(() => { entry.positioning = {available:false}; })
      .finally(refreshCharts);
  }
  return entry;
}

function refreshCharts() {
  for (const scope of ["ticket","manage"]) {
    const view = chartView[scope];
    if (view.key && $(scope === "ticket" ? "order-ticket" : "manage-position-drawer").open) drawCandles(scope);
  }
}

function setChart(scope, symbol, market, levels) {
  const view = chartView[scope];
  const wrap = $(scope + "-chart-wrap");
  const valid = typeof symbol === "string" && symbol && ["perp","spot","equity_sim"].includes(market);
  wrap.hidden = !valid;
  if (!valid) { view.key = ""; return; }
  view.symbol = symbol;
  view.market = market;
  view.levels = levels.filter(level => Number.isFinite(level.value) && level.value > 0);
  view.key = chartKey(symbol, market, view.interval);
  loadCandles(symbol, market, view.interval);
  drawCandles(scope);
}

function crowdText(info) {
  if (!info?.available) return "";
  const parts = [];
  if (Number.isFinite(info.oi_change_24h_pct)) parts.push("Open interest " + percent(info.oi_change_24h_pct, true) + " in 24h");
  if (Number.isFinite(info.long_account_pct)) parts.push(number(info.long_account_pct, 0) + "% of accounts long ("
    + info.crowding_label + ")");
  return parts.join(", ");
}

function chartDomain(candles, levels) {
  let lo = Math.min(...candles.map(c => c.l));
  let hi = Math.max(...candles.map(c => c.h));
  const last = candles.at(-1).c;
  for (const level of levels) {
    if (Math.abs(level.value / last - 1) <= CHART_OUTLIER) {
      lo = Math.min(lo, level.value);
      hi = Math.max(hi, level.value);
    }
  }
  const pad = Math.max((hi - lo) * 0.06, last * 0.0005);
  return [lo - pad, hi + pad];
}

function drawCandles(scope) {
  const view = chartView[scope];
  const entry = chartData.get(view.key);
  const root = $(scope + "-chart");
  selected(`[data-chart-scope="${scope}"]`, "chartInterval", view.interval);
  const crowd = crowdText(entry?.positioning);
  $(scope + "-crowd").hidden = !crowd;
  $(scope + "-crowd").textContent = crowd;
  $(scope + "-crowd").classList.toggle("amber-text", /Crowded/.test(entry?.positioning?.crowding_label ?? ""));
  const data = entry?.candles;
  const trend = $(scope + "-trend");
  if (!data || !data.available || !list(data.candles).length) {
    trend.textContent = "";
    root.replaceChildren(el("p", "meta chart-empty", entry?.loading || !data ? "Loading chart…" : data.reason ?? "Chart data unavailable."));
    return;
  }
  trend.textContent = data.trend_label + (data.is_delayed ? " (delayed)" : "");
  trend.className = "trend-label " + (data.trend_label === "Uptrend" ? "green-text" : data.trend_label === "Downtrend" ? "rose-text" : "");
  const candles = data.candles.slice(-50);
  const ema21 = list(data.ema21_series).slice(-candles.length);
  const W = Math.max(240, Math.round(root.clientWidth || 600)), H = Math.max(80, Math.round(root.clientHeight || 120));
  const right = 92, top = 8, bottom = 6;
  const plotW = W - right;
  const [lo, hi] = chartDomain(candles, view.levels);
  const y = value => top + (hi - value) / (hi - lo) * (H - top - bottom);
  const step = plotW / candles.length;
  const body = Math.max(1.5, step * 0.62);
  const svg = svgNode("svg", {viewBox:`0 0 ${W} ${H}`, width:W, height:H, role:"img",
    "aria-label":view.symbol + " " + view.interval + " candles, " + data.trend_label});
  for (let i = 1; i < 4; i++) {
    const gy = top + i * (H - top - bottom) / 4;
    svg.append(svgNode("line", {x1:0, x2:plotW, y1:gy, y2:gy, stroke:CHART_COLORS.grid, "stroke-width":1}));
  }
  candles.forEach((c, i) => {
    const x = i * step + step / 2;
    const color = c.c >= c.o ? CHART_COLORS.up : CHART_COLORS.down;
    svg.append(svgNode("line", {x1:x, x2:x, y1:y(c.h), y2:y(c.l), stroke:color, "stroke-width":1}));
    const top_ = y(Math.max(c.o, c.c));
    svg.append(svgNode("rect", {x:x - body / 2, y:top_, width:body, height:Math.max(1, y(Math.min(c.o, c.c)) - top_), fill:color}));
  });
  const points = ema21.map((value, i) => Number.isFinite(value) ? `${i * step + step / 2},${y(value)}` : null).filter(Boolean);
  if (points.length > 1) svg.append(svgNode("polyline", {points:points.join(" "), fill:"none", stroke:CHART_COLORS.ema,
    "stroke-width":1.2, opacity:.85}));
  const last = candles.at(-1).c;
  const lines = view.levels.map(level => ({...level, outside:level.value > hi || level.value < lo,
    y:Math.min(H - bottom, Math.max(top, y(level.value)))})).sort((a, b) => a.y - b.y);
  // Keep price tags readable when levels sit close together; the dashed lines stay exact.
  lines.forEach((line, i) => { line.tag = Math.max(line.y, i ? lines[i - 1].tag + 15 : 7); });
  const overflow = lines.length ? lines.at(-1).tag - (H - 7) : 0;
  if (overflow > 0) lines.forEach(line => { line.tag -= overflow; });
  for (const line of lines) {
    const color = CHART_COLORS[line.kind];
    svg.append(svgNode("line", {x1:0, x2:plotW, y1:line.y, y2:line.y, stroke:color, "stroke-width":1,
      "stroke-dasharray":"4 4", opacity:line.outside ? .5 : .9}));
    svg.append(svgNode("rect", {x:plotW + 3, y:line.tag - 7, width:right - 5, height:14, rx:3, fill:"#0C0C0F",
      stroke:color, "stroke-width":.8}));
    const arrow = line.outside ? (line.value > hi ? "▲ " : "▼ ") : "";
    svg.append(svgNode("text", {x:plotW + 3 + (right - 5) / 2, y:line.tag + 3.5, "text-anchor":"middle", fill:color,
      "font-size":9}, arrow + line.label + " " + price(line.value)));
  }
  const readoutBox = svgNode("rect", {x:2, y:3, height:15, width:0, rx:3, fill:"#0C0C0FE6", visibility:"hidden"});
  const readout = svgNode("text", {x:6, y:14, fill:CHART_COLORS.entry, "font-size":10, class:"chart-readout"});
  const cursor = svgNode("line", {x1:0, x2:0, y1:top, y2:H - bottom, stroke:"#3a3a44", "stroke-width":1, visibility:"hidden"});
  svg.append(cursor, readoutBox, readout);
  const show = event => {
    const box = svg.getBoundingClientRect();
    const point = event.touches?.[0] ?? event;
    const index = Math.max(0, Math.min(candles.length - 1, Math.floor((point.clientX - box.left) / box.width * W / step)));
    const c = candles[index];
    cursor.setAttribute("x1", index * step + step / 2);
    cursor.setAttribute("x2", index * step + step / 2);
    cursor.setAttribute("visibility", "visible");
    readout.textContent = stamp(c.t) + "  O " + price(c.o) + "  H " + price(c.h) + "  L " + price(c.l) + "  C " + price(c.c);
    readoutBox.setAttribute("width", Math.min(plotW - 4, readout.getComputedTextLength() + 8));
    readoutBox.setAttribute("visibility", "visible");
  };
  const hide = () => {
    cursor.setAttribute("visibility", "hidden");
    readoutBox.setAttribute("visibility", "hidden");
    readout.textContent = "";
  };
  svg.addEventListener("mousemove", show);
  svg.addEventListener("touchmove", show, {passive:true});
  svg.addEventListener("mouseleave", hide);
  svg.addEventListener("touchend", hide);
  root.replaceChildren(svg);
  root.title = "Last " + price(last) + ". Lines more than 25% from the last price are pinned to the edge with an arrow.";
}

function bracketLevels(entry, stop, target, liquidation, extra = {}) {
  const levels = [{kind:"target", label:"TP", value:target}, {kind:"entry", label:"Entry", value:entry},
    {kind:"stop", label:"SL", value:stop}, {kind:"liq", label:"Liq", value:liquidation}];
  if (Number.isFinite(extra.trigger)) levels.push({kind:"trigger", label:"Trigger", value:extra.trigger});
  if (Number.isFinite(extra.tp1)) levels.push({kind:"tp1", label:"TP1", value:extra.tp1});
  return levels;
}

// Phase 15A: resting entries and the TP1 scaled exit.
let ticketEntry = "MARKET";
let tp1Slice = 50;

function resetEntryTerms() {
  ticketEntry = "MARKET";
  tp1Slice = 50;
  $("ticket-entry").value = "";
  $("ticket-ttl").value = "24";
  $("ticket-tp1").value = "";
  $("ticket-be").checked = false;
  $("ticket-scale").open = false;
  applyEntryType();
  selected("[data-tp1-slice]", "tp1Slice", "50");
}

function applyEntryType() {
  selected("[data-entry]", "entry", ticketEntry);
  const resting = ticketEntry !== "MARKET";
  $("entry-fields").hidden = $("entry-help").hidden = !resting;
  $("ticket-entry").disabled = $("ticket-ttl").disabled = !resting;
  text("entry-help", ticketEntry === "LIMIT" ? "Buys a dip (or sells a bounce) at your price or better. Fills at exactly your price."
    : ticketEntry === "STOP_ENTRY" ? "Enters only once price breaks through your level, at the market with normal slippage." : "");
}

function entryTerms() {
  const terms = {};
  if (ticketEntry !== "MARKET") Object.assign(terms, {order_type:ticketEntry, trigger_price:$("ticket-entry").valueAsNumber,
    ttl_hours:Number($("ticket-ttl").value)});
  const tp1 = $("ticket-tp1").valueAsNumber;
  if (Number.isFinite(tp1)) Object.assign(terms, {tp1_price:tp1, tp1_close_pct:tp1Slice,
    auto_breakeven_on_tp1:$("ticket-be").checked});
  return terms;
}

function entryProblem(p, quote) {
  if (ticketEntry === "MARKET") return null;
  const entry = $("ticket-entry").valueAsNumber;
  if (!(entry > 0)) return "Enter the entry price for this order.";
  if (!quote) return "Waiting for a fresh quote to place this order against.";
  const sign = p.direction === "LONG" ? 1 : -1;
  const touch = sign === 1 ? quote.ask : quote.bid;
  if (ticketEntry === "LIMIT" && sign * (entry - touch) >= 0)
    return "A pullback entry must be " + (sign === 1 ? "below" : "above") + " the current price (" + price(touch) + ").";
  if (ticketEntry === "STOP_ENTRY" && sign * (entry - touch) <= 0)
    return "A breakout entry must be " + (sign === 1 ? "above" : "below") + " the current price (" + price(touch) + ").";
  return null;
}

function tp1Problem(p, entry, target) {
  const tp1 = $("ticket-tp1").valueAsNumber;
  if (!Number.isFinite(tp1)) return $("ticket-be").checked ? "Set a TP1 price to use auto-breakeven." : null;
  const sign = p.direction === "LONG" ? 1 : -1;
  return sign * (tp1 - entry) > 0 && sign * (target - tp1) > 0 ? null : "TP1 must be between the entry and the Take Profit.";
}

function sameDirectionCount(p, open) {
  return ["spot","perp"].includes(p?.market_type)
    ? open.filter(row => ["spot","perp"].includes(row.market_type) && row.direction === p.direction).length : 0;
}

function sameDirectionBlocked(p, open) {
  const cap = snapshot.settings?.max_same_direction_crypto;
  return Number.isFinite(cap) && ["spot","perp"].includes(p?.market_type) && sameDirectionCount(p, open) >= cap;
}

function sameDirectionMessage(p, open) {
  const count = sameDirectionCount(p, open);
  return "You already have " + count + " open " + p?.direction + " crypto trade" + (count === 1 ? "" : "s")
    + " (limit: " + snapshot.settings?.max_same_direction_crypto + "). Close one or raise the limit in Settings.";
}

function renderTicket() {
  const manual = manualOrder;
  const manualQuote = manual ? manualTicketQuote() : null;
  const reference = manualQuote ?? manual?.quote;
  let p = manual ? {symbol:manual.symbol, market_type:manual.market, direction:manual.direction,
    ref_price:reference ? (reference.bid+reference.ask)/2 : NaN} : findProposal(ticketId);
  const message = $("ticket-message");
  const current = Boolean(manual) || proposalAvailable(p);
  const busy = manual ? manual.busy : proposalRequests.has(ticketId) || bulkInFlight;
  if (manual) {
    $("manual-fetch").disabled=!manual.symbol || manual.loading || busy;
    $("manual-symbol").disabled=$("manual-market").disabled=busy;
    document.querySelector('[data-manual-direction="LONG"]').disabled=busy;
    document.querySelector('[data-manual-direction="SHORT"]').disabled=busy || manual.market==="spot";
    text("manual-fetch",manual.loading ? "Fetching…" : "Fetch Price");
  }
  $("ticket-reject").disabled = !current || busy;
  $("ticket-approve").disabled = true;
  if (!p) {
    text("ticket-message", "This proposal is no longer in the current snapshot.");
    return false;
  }
  const limits = snapshot.paper_limits;
  const maxRisk = Math.min(1, limits?.max_risk_pct ?? 1);
  $("ticket-risk").max = maxRisk;
  const payload = ticketPayload();
  const {risk_pct, margin_usd, stop_loss, take_profit} = payload;
  const open = list(snapshot.open_positions);
  const resting = ticketEntry !== "MARKET";
  const entryPrice = $("ticket-entry").valueAsNumber;
  const live = p;
  if (resting && entryPrice > 0) p = {...p, ref_price:entryPrice};
  const equity = snapshot.account?.equity_usd;
  const orderReserve = snapshot.account?.reserved_order_margin_usd ?? 0;
  const marginAvailable = limits && Number.isFinite(equity)
    ? Math.max(0, equity * limits.max_portfolio_notional_x - marginReserved(open) - orderReserve) : null;
  const marginInput = $("ticket-margin-amount");
  marginInput.max = marginAvailable ?? "";
  const {risk, reward} = bracketMath(p, stop_loss, take_profit);
  const validity = {
    "ticket-risk": risk_pct === undefined || (risk_pct >= .0001 && risk_pct <= maxRisk),
    "ticket-margin-amount": margin_usd === undefined ||
      (margin_usd >= 10 && marginAvailable !== null && margin_usd <= marginAvailable),
    "ticket-stop": stop_loss >= 1e-12 && stop_loss <= 1e12 && risk > 0,
    "ticket-target": take_profit >= 1e-12 && take_profit <= 1e12 && reward > 0,
  };
  Object.entries(validity).forEach(([id, valid]) => $(id).setAttribute("aria-invalid", String(!valid)));
  const valid = Object.values(validity).every(Boolean);
  const now = serverNow();
  const quote = manual ? manualQuote : ticketQuote(live, now, limits?.max_quote_age_ms ?? 3000);
  const mark = quote ? (quote.bid + quote.ask) / 2 : null;
  const drift = mark !== null && live.ref_price > 0 ? 100 * (mark / live.ref_price - 1) : null;
  const caution = Math.abs(drift) >= 2;
  text("ticket-live", quote ? price(mark) + " · " + percent(drift, true) + " vs ref · " +
    quote.label + " · " + duration(age(quote.received_ts_ms), true) + " old" +
    (caution ? " · Price drift ≥2%" : "") : manual && reference && reference.market_state==="CLOSED"
    ? "Market closed · Last price " + price(p.ref_price) : "No fresh quote available for this estimate");
  $("ticket-live").classList.toggle("amber-text", caution || !quote);
  // A resting order is sized as if filled at its entry price, which is how the desk reserves its margin.
  const sizingQuote = resting && entryPrice > 0 && quote ? {...quote, bid:entryPrice, ask:entryPrice} : quote;
  const estimate = valid && sizingQuote && limits ? ticketEstimate(p, payload, sizingQuote, limits, open, equity) : {};
  const isPerp = p.market_type === "perp";
  const guard = !quote && valid && isPerp && payload.leverage > 1 && limits
    ? ticketEstimate(p, payload, {bid:p.ref_price * .9998, ask:p.ref_price * 1.0002}, limits, open, equity)
    : estimate;
  const lever = payload.leverage;
  text("ticket-margin", isPerp ? marginName(payload.margin_mode) + " · " + lever + "x ▾" : "1x · Spot / Stock");
  $("ticket-margin").disabled = !isPerp || !current || busy;
  const restingLabel = ticketEntry === "LIMIT" ? "Limit" : "Stop Entry";
  text("ticket-approve", resting ? "Place " + restingLabel + " Order" : manual ? "Place Paper Order" :
    "Approve Trade (" + (isPerp ? leverageLabel(payload.margin_mode, lever) : "1x") + ")");
  renderLadder($("ticket-ladder"), p, stop_loss, take_profit);
  text("ticket-power-label", "Buying Power (" + lever + "x)");
  text("ticket-power", usd(limits && Number.isFinite(equity) ? Math.max(0, equity * limits.max_position_notional_x * lever) : null));
  text("ticket-notional", Number.isFinite(estimate.notional) ?
    usd(estimate.notional) + " (" + number(estimate.qty, 6) + " units)" : "—");
  text("ticket-margin-used", usd(estimate.margin));
  text("ticket-margin-available", usd(marginAvailable));
  text("ticket-loss", Number.isFinite(estimate.loss) ?
    usd(-estimate.loss, true) + " (" + percent(-100 * estimate.loss / equity) + ")" : "—");
  text("ticket-gain", Number.isFinite(estimate.gain) ?
    usd(estimate.gain, true) + " (" + number(estimate.ratio) + ":1)" : "—");
  text("ticket-liquidation", Number.isFinite(estimate.liquidation) ? "$" + price(estimate.liquidation) : "—");
  $("ticket-liquidation").classList.toggle("rose-text", Boolean(guard.stopBeyondLiquidation));
  text("ticket-fees", usd(estimate.fees));
  text("ticket-binding", estimate.binding ?? "—");
  renderRealism(p, estimate, manual);
  const liquidation = isPerp && lever > 1 ? (estimate.liquidation ?? guard.liquidation) : null;
  setChart("ticket", p.symbol, p.market_type, bracketLevels(resting ? live.ref_price : p.ref_price, stop_loss, take_profit,
    liquidation, {trigger:resting ? entryPrice : NaN, tp1:$("ticket-tp1").valueAsNumber}));
  const entryIssue = entryProblem(live, quote);
  const tp1Issue = tp1Problem(p, p.ref_price, take_profit);
  const workingCount = list(snapshot.working_orders).filter(row => row.status === "WORKING").length;
  const remaining = p.expires_ts_ms - now;
  const equityQuote = p.market_type === "equity_sim" &&
    (manual ? reference : list(snapshot.equity_tape).find(row => row.symbol === p.symbol));
  const blockers = [
    [!deskState().fresh, "Waiting for a fresh snapshot. Prices on screen may be out of date."],
    [!current, "This proposal is no longer pending."],
    [!manual && remaining < 5000, "Proposal expires in under 5 seconds."],
    [manual && !reference, "Enter a symbol and fetch a price."],
    [snapshot.settings?.execution_mode === "PAUSED", "Paper approvals are paused."],
    [snapshot.account?.halted_ts_ms != null, "Drawdown circuit breaker is latched."],
    [open.some(position => position.symbol === p.symbol), "Open position already exists for symbol."],
    [limits && open.length >= limits.max_open_positions, "Maximum open paper positions reached."],
    [sameDirectionBlocked(p, open), sameDirectionMessage(p, open)],
    [p.market_type === "equity_sim" && (!equityQuote || equityQuote.market_state === "CLOSED"), "Equity market is closed."],
    [manual && !quote, "Waiting for a fresh quote."],
    [Boolean(entryIssue), entryIssue],
    [resting && workingCount >= 10, "You already have 10 working orders. Cancel one first."],
    [resting && list(snapshot.working_orders).some(row => row.status === "WORKING" && row.symbol === p.symbol),
      "A working order already exists for this symbol."],
    [Boolean(tp1Issue), tp1Issue],
    [manual && !$("manual-trail").validity.valid, "Trailing Stop must be from 0.25% to 25%."],
    [!validity["ticket-risk"], "Risk must be between 0.0001% and " + maxRisk + "%."],
    [!validity["ticket-margin-amount"], marginAvailable >= 10
      ? "Enter margin from $10 to " + usd(marginAvailable) + "." : "Available margin is below $10."],
    [!valid, resting ? "Stop loss and take profit must bracket the entry price in the trade direction."
      : "Stop loss and take profit must bracket the reference in the trade direction."],
    [!resting && estimate.outside, "Live price already outside bracket."],
    [estimate.noQuantity, "No trade size fits the current limits."],
    [guard.liquidationBeforeEntry || guard.stopBeyondLiquidation, STOP_LIQUIDATION_ERROR],
  ];
  const blocker = blockers.find(([blocked]) => blocked)?.[1];
  const serviceError = message.dataset.error;
  text("ticket-message", serviceError || blocker || (manual ? "" : "Expires in " + duration(remaining / 1000, true)));
  message.className = "meta " + (blocker || serviceError ? "rose-text" : "");
  $("ticket-approve").disabled = Boolean(blocker) || busy;
  return !blocker && !busy;
}

async function bulkReject() {
  if (!visiblePending.length || bulkInFlight) return;
  const ids = visiblePending.slice();
  if (!await confirmAction("Reject filtered proposals?",
    "Reject " + ids.length + " visible pending proposal" + (ids.length === 1 ? "" : "s") + ". This records a decision for each proposal.",
    "Reject " + ids.length, true)) return;
  bulkInFlight = true;
  renderProposals();
  let done = 0;
  const failed = [];
  try {
    for (const id of ids) {
      try {
        await post("/api/proposals/" + id + "/reject", {note:"Bulk rejected from dashboard"});
        done++;
      } catch (error) { failed.push("#" + id + " " + error.message); }
    }
    notify("Rejected " + done + " of " + ids.length + " proposals" +
      (failed.length ? "\n" + failed.join("\n") : ""), Boolean(failed.length));
    await refresh();
  } finally { bulkInFlight = false; renderProposals(); }
}

let equitySort = { key: "symbol", ascending: true };
let newsFilter = "all";

function equityAge(row) {
  return age(row.source_ts_ms) ?? row.staleness_sec;
}

function freshness(ts, delayed = false, stale = false) {
  const element = badge("");
  if (Number.isFinite(ts)) element.dataset.age = ts;
  element.dataset.delayed = delayed ? "1" : "0";
  element.dataset.stale = stale ? "1" : "0";
  return element;
}

function updateFreshness() {
  for (const element of $("view-markets").querySelectorAll("[data-delayed]")) {
    const seconds = element.dataset.age === undefined ? null : age(Number(element.dataset.age));
    const delayed = element.dataset.delayed === "1";
    const stale = element.dataset.stale === "1" && seconds > preferences.stale;
    element.textContent = (delayed ? "DELAYED" : seconds === null ? "AGE UNKNOWN" : stale ? "STALE" : "LIVE")
      + (seconds === null ? "" : " " + duration(seconds));
    element.className = "badge " + (delayed || stale ? "amber" : seconds === null ? "" : "emerald");
  }
}

function compareValues(a,b,key) {
  const left = key === "age" ? equityAge(a) : a[key];
  const right = key === "age" ? equityAge(b) : b[key];
  if (typeof left === "string") return left.localeCompare(right ?? "");
  return (left ?? Infinity) === (right ?? Infinity) ? 0 : (left ?? Infinity) > (right ?? Infinity) ? 1 : -1;
}

function renderDeskEvent() {
  const calendar = snapshot?.macro_calendar;
  const now = serverNow();
  const active = calendar?.active_event;
  const next = calendar?.next_major;
  const until = (next?.ts_ms - now) / 1000;
  const label = active?.impact === "HIGH" ? "Event Window Active: " + active.name
    : until >= 0 && until < DAY / 1000 ? "Next Event: " + next.name + " in " + duration(until,true) : "";
  $("desk-event").hidden = !label;
  text("desk-event",label);
}

function updateReleaseCountdowns() {
  for (const node of nodes("#economic-releases [data-release]")) {
    const seconds = (Number(node.dataset.release) - serverNow()) / 1000;
    node.textContent = seconds > 0 ? "In " + duration(seconds,true) : "Scheduled now";
  }
}

function marketTrade(symbol, market, livePrice) {
  const button = action("Trade", () => openManualTicket(symbol,market), "button market-trade");
  button.setAttribute("aria-label","Trade " + symbol + " " + (market === "equity_sim" ? "stock" : market));
  const bell = action("", () => openAlertDialog(symbol, market, livePrice), "icon-button alert-bell");
  bell.setAttribute("aria-label", "Set price alert for " + symbol);
  bell.title = "Set price alert";
  const icon = svgNode("svg", {viewBox:"0 0 16 16", width:14, height:14, "aria-hidden":"true"});
  icon.append(svgNode("path", {d:"M8 2a4 4 0 0 0-4 4v2.6L2.8 11h10.4L12 8.6V6a4 4 0 0 0-4-4Zm-1.6 10.5a1.6 1.6 0 0 0 3.2 0",
    fill:"none", stroke:"currentColor", "stroke-width":1.3, "stroke-linejoin":"round"}));
  bell.append(icon);
  const group = el("span", "row-actions");
  group.append(bell, button);
  return group;
}

// Phase 15B: funding scanner, sector pulse and correlations.
let fundingSort = {key:"funding_8h_bps", ascending:false, magnitude:true};
let intelView = "sectors";

function crowdingLabel(tag) {
  return tag === "CROWDED_LONG" ? "Crowded long" : tag === "CROWDED_SHORT" ? "Crowded short" : "—";
}

function renderFunding() {
  const rows = list(snapshot.funding_scanner);
  $("funding-card").hidden = snapshot.funding_scanner === undefined;
  const newest = rows.length ? Math.max(...rows.map(row => row.received_ts_ms)) : null;
  text("funding-age", newest ? duration(age(newest), true) + " old" : "No fresh scan");
  const value = row => fundingSort.key === "funding_8h_bps" && fundingSort.magnitude ? Math.abs(row.funding_8h_bps) : row[fundingSort.key];
  const sorted = rows.slice().sort((a, b) => {
    const left = value(a), right = value(b);
    const order = typeof left === "string" || typeof right === "string" ? String(left ?? "").localeCompare(String(right ?? ""))
      : (left ?? -Infinity) - (right ?? -Infinity);
    return (fundingSort.ascending ? 1 : -1) * order || a.symbol.localeCompare(b.symbol);
  });
  for (const button of nodes("#funding-sort button")) {
    const cell = button.closest("th");
    if (button.dataset.key === fundingSort.key) cell.setAttribute("aria-sort", fundingSort.ascending ? "ascending" : "descending");
    else cell.removeAttribute("aria-sort");
  }
  table("funding-body", sorted, row => [[row.symbol, "mono"], [number(row.funding_8h_bps, 2, true), "num " + tone(row.funding_8h_bps)],
    [percent(row.annualized_funding_pct, true), "num"], [number(row.basis_bps, 1, true), "num"],
    [duration(Math.max(0, row.next_funding_ts_ms - serverNow()) / 1000, true), "num mono"],
    [crowdingLabel(row.extreme_tag), row.extreme_tag ? "amber-text" : "meta"],
    marketTrade(row.symbol, "perp", row.mark_price)], 7, "Waiting for the funding scan (needs Binance futures access)");
}

function renderIntel() {
  const intel = snapshot.market_intel;
  $("intel-card").hidden = !intel;
  if (!intel) return;
  selected("[data-intel]", "intel", intelView);
  $("intel-sectors").hidden = intelView !== "sectors";
  $("intel-correlations").hidden = intelView !== "correlations";
  const sectors = list(intel.sectors);
  const widest = Math.max(1, ...sectors.map(row => Math.abs(row.avg_day_change_pct)));
  if (!sectors.length) empty($("intel-sectors"), "No stock quotes yet");
  else $("intel-sectors").replaceChildren(...sectors.map(row => {
    const line = el("div", "sector-row");
    const bar = el("div", "sector-bar");
    const fill = el("span", row.avg_day_change_pct >= 0 ? "up" : "down");
    fill.style.width = (50 * Math.abs(row.avg_day_change_pct) / widest) + "%";
    bar.append(fill);
    line.append(el("strong", "", row.sector), bar, el("span", "num " + tone(row.avg_day_change_pct), percent(row.avg_day_change_pct, true)),
      el("span", "meta", "Leader " + row.leader_symbol + " " + percent(row.leader_change_pct, true)
        + (row.symbol_count > 1 ? ", laggard " + row.laggard_symbol + " " + percent(row.laggard_change_pct, true) : "")));
    return line;
  }));
  const pairs = list(intel.correlations);
  const names = [];
  for (const pair of pairs) for (const [symbol, label] of [[pair.a, pair.label.split("–")[0]], [pair.b, pair.label.split("–")[1]]])
    if (!names.some(item => item[0] === symbol)) names.push([symbol, label]);
  const lookup = (a, b) => pairs.find(pair => (pair.a === a && pair.b === b) || (pair.a === b && pair.b === a));
  const head = el("tr");
  head.append(el("th"), ...names.map(([, label]) => el("th", "num", label)));
  $("corr-head").replaceChildren(head);
  $("corr-body").replaceChildren(...names.map(([symbol, label]) => {
    const row = el("tr");
    row.append(el("th", "", label), ...names.map(([other]) => {
      if (other === symbol) return el("td", "num meta", "1.00");
      const pair = lookup(symbol, other);
      const r = pair?.r;
      const cell = el("td", "num " + (r >= .6 ? "corr-strong" : r <= -.4 ? "corr-inverse" : r == null ? "meta" : ""),
        r == null ? "—" : number(r, 2, true));
      cell.title = pair ? pair.summary : "";
      return cell;
    }));
    return row;
  }));
  const filled = pairs.filter(pair => pair.r != null).length;
  text("corr-note", "Hourly returns over 7 days. Each pair needs " + intel.min_pairs + " aligned hours. " + (filled
    ? filled + " of " + pairs.length + " pairs have enough data; — means not enough yet." : "Collecting aligned market hours…"));
}

// Phase 14E: price alerts, weekly review and Telegram commands.
let alertDraft = null;
let seenAlerts;

function openAlertDialog(symbol, market, livePrice) {
  alertDraft = {symbol, market, condition:"ABOVE"};
  text("alert-dialog-title", "Set Price Alert: " + symbol);
  text("alert-dialog-meta", market === "equity_sim" ? "Stock / ETF (delayed)" : market === "perp" ? "Perpetual" : "Spot");
  text("alert-live", Number.isFinite(livePrice) ? "Last price " + price(livePrice) : "No recent price");
  $("alert-price").value = Number.isFinite(livePrice) ? Number(livePrice.toPrecision(6)) : "";
  $("alert-note").value = "";
  text("alert-error", "");
  selected("[data-alert-condition]", "alertCondition", "ABOVE");
  $("alert-dialog").showModal();
  $("alert-price").focus();
}

async function submitAlert(event) {
  event.preventDefault();
  const target = $("alert-price").valueAsNumber;
  if (!alertDraft || !(target > 0)) return text("alert-error", "Enter a target price above zero.");
  $("alert-save").disabled = true;
  try {
    await post("/api/alerts", {symbol:alertDraft.symbol, market_type:alertDraft.market, condition:alertDraft.condition,
      target_price:target, note:$("alert-note").value});
    $("alert-dialog").close();
    notify("Alert set: " + alertDraft.symbol + " " + (alertDraft.condition === "ABOVE" ? "above " : "below ") + price(target));
    await refresh();
  } catch (error) {
    text("alert-error", error.message);
  } finally {
    $("alert-save").disabled = false;
  }
}

async function cancelPriceAlert(id) {
  try {
    await post("/api/alerts/" + id + "/cancel", {});
    notify("Alert cancelled");
    await refresh();
  } catch (error) {
    notify(error.message, true);
  }
}

function conditionText(row) {
  return row.condition === "ABOVE" ? "Rises above" : "Falls below";
}

function renderAlerts() {
  const rows = list(snapshot.price_alerts);
  const active = rows.filter(row => row.status === "ACTIVE");
  text("alerts-count", active.length + " active");
  table("alerts-body", active, row => [[row.symbol, "mono"], conditionText(row), [price(row.target_price), "num"],
    row.note || "—", action("Cancel", () => cancelPriceAlert(row.id), "button")], 5, "No active alerts. Use the bell on a market row.");
  table("alerts-history", rows.filter(row => row.status !== "ACTIVE"), row => [[row.symbol, "mono"], conditionText(row),
    [price(row.target_price), "num"], row.status === "TRIGGERED" ? "Hit at " + price(row.triggered_price) : "Cancelled",
    [stamp(row.triggered_ts_ms ?? row.cancelled_ts_ms), "mono"]], 5, "Nothing yet");
}

function detectAlerts(rows) {
  const fired = rows.filter(row => row.status === "TRIGGERED");
  if (!seenAlerts) {
    seenAlerts = new Set(fired.map(row => row.id));
    return;
  }
  const fresh = fired.filter(row => !seenAlerts.has(row.id));
  fresh.forEach(row => seenAlerts.add(row.id));
  if (!fresh.length) return;
  const first = fresh[0];
  notify("Price alert: " + first.symbol + " " + lower(conditionText(first)) + " " + price(first.target_price)
    + " (hit " + price(first.triggered_price) + ")" + (fresh.length > 1 ? ", plus " + (fresh.length - 1) + " more" : ""));
  if (preferences.chime) chime().catch(() => {});
  if (preferences.notification && "Notification" in window && Notification.permission === "granted") {
    try {
      for (const row of fresh) new Notification("Price alert: " + row.symbol, {body:conditionText(row) + " " + price(row.target_price)});
    } catch { /* The browser may disable notifications for the current window. */ }
  }
}

async function toggleTelegramCommands() {
  const box = $("telegram-commands");
  const enable = box.checked;
  if (enable && !await confirmAction("Enable Telegram commands?", "Your Telegram chat will be able to read desk status "
    + "and pause new entries. It can never approve trades, place orders or turn on AUTO.", "Enable")) {
    box.checked = false;
    return;
  }
  box.disabled = true;
  try {
    await post("/api/settings/mode", {telegram_commands_enabled: enable});
    notify(enable ? "Telegram commands on. The engine picks this up within 15 seconds." : "Telegram commands off.");
    await refresh();
  } catch (error) {
    box.checked = !enable;
    notify(error.message, true);
  } finally {
    box.disabled = false;
  }
}

function renderMarkets() {
  const releases = list(snapshot.macro_calendar?.upcoming);
  $("economic-releases").replaceChildren(...releases.map(release => {
    const line = el("li","release-row");
    const name = el("span","",release.name);
    const date = el("time","meta",stamp(release.ts_ms));
    date.dateTime = new Date(release.ts_ms).toISOString();
    const countdown = el("span","mono");
    countdown.dataset.release = release.ts_ms;
    const impact = badge(release.impact === "HIGH" ? "High impact" : "Medium impact",
      release.impact === "HIGH" ? "event-risk" : "");
    line.append(name,date,countdown,impact);
    return line;
  }));
  if (!releases.length) $("economic-releases").append(el("li","meta","No upcoming releases scheduled."));
  updateReleaseCountdowns();
  const matchesMarket = row => !marketFilter || row.symbol === marketFilter;
  $("clear-market-filter").hidden = !marketFilter;
  text("clear-market-filter",marketFilter ? marketFilter + " ×" : "");
  const search = lower($("equity-search").value.trim());
  const equities = list(snapshot.equity_tape).filter(row => matchesMarket(row) && lower(row.symbol).includes(search)).sort((a,b) =>
    (equitySort.ascending ? 1 : -1)*compareValues(a,b,equitySort.key) || a.symbol.localeCompare(b.symbol));
  for (const button of nodes("#equity-sort button")) {
    const col = button.closest("th");
    if (button.dataset.key === equitySort.key) col.setAttribute("aria-sort",equitySort.ascending ? "ascending" : "descending");
    else col.removeAttribute("aria-sort");
  }
  table("equity-body",equities,row=>[[row.symbol,"mono"],row.market_state,[price(row.price),"num"],
    [percent(row.gap_pct,true),"num " + (Math.abs(row.gap_pct)>=5 ? "amber-text" : tone(row.gap_pct))],
    [percent(row.day_change_pct,true),"num "+tone(row.day_change_pct)],freshness(row.source_ts_ms, row.is_delayed === 1),
    marketTrade(row.symbol,"equity_sim",row.price)
  ],7,"No matching equity quotes");
  const sort = $("mover-sort").value;
  const movers = list(snapshot.crypto_movers).filter(matchesMarket).sort((a,b) => sort === "quote_volume" ? b.quote_volume-a.quote_volume
    : Math.abs(b.day_change_pct)-Math.abs(a.day_change_pct));
  const compact = new Intl.NumberFormat("en-US",{style:"currency",currency:"USD",notation:"compact",maximumFractionDigits:2});
  table("mover-body",movers,row=>[[row.symbol,"mono"],[price(row.price),"num"],
    [percent(row.day_change_pct,true),"num "+tone(row.day_change_pct)],
    [Number.isFinite(row.quote_volume) ? compact.format(row.quote_volume) : "—","num"],marketTrade(row.symbol,"perp",row.price)],5,"No active movers above the scan threshold");
  const crypto = list(snapshot.market_tape?.crypto).filter(matchesMarket);
  text("bbo-legend", "Stale after " + preferences.stale + "s");
  const bps = value => Number.isFinite(value) ? number(value,2,true) + " bps" : "—";
  table("bbo-body",crypto,row=>[[row.symbol,"mono"],row.market_type?.toUpperCase(),[price(row.bid),"num"],[price(row.ask),"num"],
    [bps(row.spread_bps),"num"],[bps(Number.isFinite(row.funding_rate) ? row.funding_rate*10000 : null),"num "+tone(row.funding_rate)],
    freshness(row.received_ts_ms,row.is_delayed===1,true),
    marketTrade(row.symbol,row.market_type,Number.isFinite(row.bid) && Number.isFinite(row.ask) ? (row.bid+row.ask)/2 : null)],8,"No core crypto quotes");
  renderAlerts();
  renderFunding();
  renderIntel();
  table("macro-body",list(snapshot.market_tape?.macro).filter(matchesMarket),row=>[[row.symbol,"mono"],row.asset_class,
    [price(row.price),"num"],[percent(row.change_pct,true),"num "+tone(row.change_pct)],
    freshness(row.source_ts_ms,row.is_delayed===1)],5,"No macro quotes");
  renderNews();
  updateFreshness();
}

function renderNews() {
  const term = lower($("news-search").value.trim());
  const articles = list(snapshot.news).map(row => {
    const tags = new Set(list(row.tags));
    if (/\bsec\b|edgar/i.test(row.source)) tags.add("sec");
    return {row,tags};
  }).filter(({row,tags}) => (newsFilter === "all" || tags.has(newsFilter))
    && lower(row.title + " " + row.source).includes(term));
  const root = $("news-list");
  if (!articles.length) return empty(root,"No headlines match");
  root.replaceChildren(...articles.map(({row,tags}) => {
    const item = el("article","feed-item");
    const header = el("div","head-group");
    header.append(el("time","mono",stamp(row.published_ts_ms)), el("span","meta",row.source),
      ...[...tags].map(tag => badge(tag,tag === "sec" ? "cyan" : "")));
    item.append(header,safeLink(row.url,row.title,"headline"));
    return item;
  }));
}

function summary(label,value) {
  const item = el("span","",label);
  item.append(el("strong","mono",value));
  return item;
}

const QUOTE_SOURCES = {live_bbo:"Live order book", mover_rest_24hr:"24h mover price (delayed)",
  equity_delayed:"Delayed stock quote"};
const JOURNAL_TAGS = ["Clean Setup","Good Discipline","News Shock","Chased Entry","Tight Stop","Early Exit",
  "Held Too Long","Liquidation Lesson"];
let calibrationView = "detail";
let reviewId = null;

function bps(value) {
  return Number.isFinite(value) ? number(value,1,true)+" bps" : "—";
}

function waited(ms) {
  return Number.isFinite(ms) ? (ms < 1000 ? number(ms,0)+" ms" : duration(ms/1000,true)) : "—";
}

function reviewSummary(row) {
  const tags = list(row.journal_tags);
  if (!tags.length && !row.journal_note) return el("span","meta","Not reviewed");
  return el("span","",tags.length ? tags.join(", ") : "Note only");
}

function sampleLabel(n) {
  return n === 1 ? "1 trade" : number(n,0)+" trades";
}

function renderQuality() {
  const q = snapshot.execution_quality;
  const facts = $("quality-facts");
  if (!q) {
    text("quality-sample","Not available until the database is upgraded.");
    return facts.replaceChildren();
  }
  text("quality-sample", q.sample_count === 0 ? "No fills recorded yet."
    : q.low_sample ? "Low sample: "+sampleLabel(q.sample_count)+". Treat these as anecdotes, not evidence."
    : sampleLabel(q.sample_count)+" with telemetry.");
  const row = (label, value, title, note) => {
    const item = el("div");
    const term = el("dt","",label);
    term.title = title;
    const detail = el("dd","mono",value);
    if (note) detail.append(el("small","meta"," "+note));
    item.append(term,detail);
    return item;
  };
  const drag = q.fee_funding_drag_pct;
  facts.replaceChildren(
    row("Approval to fill", waited(q.avg_approval_to_fill_ms),
      "Average time from your approval or ticket to the paper fill. Automatic trades are excluded.",
      q.approval_sample_count ? "n="+q.approval_sample_count : ""),
    row("Entry drift", bps(q.avg_drift_bps),
      "Average gap between the idea's reference price and the paper fill. Positive means you paid up; negative means a better fill.",
      q.drift_sample_count ? "n="+q.drift_sample_count : ""),
    row("Fills on delayed quotes", percent(q.delayed_fill_pct),
      "Share of fills that used a delayed stock quote or the 24h mover price instead of a live order book.",
      q.sample_count ? "n="+q.sample_count : ""),
    row("Fees and funding drag", Number.isFinite(drag) ? number(drag,2,true)+"% of start" : "—",
      "Fees paid minus funding received, against the starting balance. Positive is a cost.",
      usd(q.total_fees_usd)+" fees, "+usd(q.total_funding_usd,true)+" funding"),
  );
}

function renderReadiness() {
  const r = snapshot.auto_readiness;
  const checks = list(r?.checks);
  text("readiness-summary", r ? checks.filter(c=>c.passed).length+" of "+checks.length+" passed" : "—");
  table("readiness-body",checks,check=>[check.label,
    [check.passed ? "Passed" : "Not yet", check.passed ? "green-text" : "amber-text"], [check.detail,"meta"]],
    3,"Not available until the database is upgraded");
}

function readinessText(r, label = "Readiness (advisory, never blocks trading): ") {
  const checks = list(r?.checks);
  if (!checks.length) return "";
  if (r.ready) return label+"all "+checks.length+" checks passed.";
  return label+checks.filter(c=>c.passed).length+" of "+checks.length+" checks passed. Not yet: "
    + checks.filter(c=>!c.passed).map(c=>c.label.toLowerCase()).join(", ")+".";
}

const CALIBRATION_NAMES = {
  by_score_bucket:["Score", row => "Score "+row.bucket],
  by_trigger:["Signal type", row => ({CATALYST:"News Catalysts", MOVER:"Crypto Movers"}[row.trigger_type]
    ?? ideaName(row.trigger_type))],
  by_decision:["Decision", row => ({APPROVED:"Trades you approved", REJECTED:"Ideas you skipped",
    EXPIRED:"Ideas that expired"}[row.decision])],
};

function renderCalibration() {
  selected("[data-calibration]","calibration",calibrationView);
  const views = snapshot.calibration;
  const detail = calibrationView === "detail" || !views;
  const outcomes = list(snapshot.outcome_summary);
  $("outcome-table").hidden = !detail || !outcomes.length;
  $("calibration-table").hidden = detail;
  const note = $("calibration-note");
  note.hidden = detail;
  if (detail) {
    $("outcome-empty").hidden = outcomes.some(row => row.resolved_count);
    return;
  }
  const items = list(views[calibrationView]);
  $("outcome-empty").hidden = items.some(row => row.resolved_count);
  const [heading, name] = CALIBRATION_NAMES[calibrationView];
  text("calibration-group", heading);
  note.textContent = "Hit rates appear once a group has "+views.rate_threshold+" observed ideas. Under "
    + views.low_sample_threshold+" they are labelled low sample."
    + (calibrationView === "by_decision" ? " Skipped and expired ideas are hypothetical outcomes, so this comparison is selection biased." : "");
  table("calibration-body",items,row=>[name(row),[row.resolved_count+" / "+row.count,"num"],
    [percent(row.target_hit_pct),"num"],[percent(row.stop_hit_pct),"num"],[percent(row.avg_4h_pct,true),"num"],
    [percent(row.avg_mfe_pct,true),"num"],[percent(row.avg_mae_pct,true),"num"],
    [row.rates_withheld ? "Too few to rate" : row.low_sample ? "Low sample" : "", row.low_sample ? "amber-text" : ""]],
    8,"No observed ideas yet");
}

function openReview(id) {
  const trade = findClosedTrade(id);
  if (!trade) return notify("That trade is no longer in the latest closed trades",true);
  reviewId = id;
  text("review-title","Trade #"+trade.id+" "+trade.symbol+" "+lower(trade.direction));
  const fact = (label,value) => { const item = el("div"); item.append(el("dt","",label),el("dd","mono",value)); return item; };
  $("review-facts").replaceChildren(
    fact("Entry / exit", price(trade.entry_price)+" / "+price(trade.exit_price)),
    fact("Exit reason", trade.exit_reason ?? "—"),
    fact("Net P&L", usd(trade.net_pnl_usd,true)),
    fact("Entry drift (simulated)", bps(trade.ref_to_fill_drift_bps)),
    fact("Entry quote", QUOTE_SOURCES[trade.entry_quote_source] ?? "Not recorded"),
    fact("Quote age at fill", waited(trade.entry_quote_age_ms)),
    fact("Approval to fill", waited(trade.approval_to_fill_ms)),
  );
  const partials = list(trade.partials);
  $("review-partials").replaceChildren(...(partials.length ? [el("p","meta","Partial trims"),
    ...partials.map(p => el("p","meta mono",stamp(p.ts_ms)+"  "+number(p.close_pct,0)+"% at "+price(p.exit_price)
      +", "+usd(p.net_pnl_usd,true)))] : []));
  const chosen = new Set(list(trade.journal_tags));
  $("review-tag-list").replaceChildren(...JOURNAL_TAGS.map(tag => {
    const label = el("label");
    const box = el("input");
    box.type = "checkbox"; box.value = tag; box.checked = chosen.has(tag);
    box.addEventListener("change",limitReviewTags);
    label.append(box," "+tag);
    return label;
  }));
  limitReviewTags();
  $("review-note").value = trade.journal_note ?? "";
  $("review-error").hidden = true;
  $("trade-review").showModal();
}

function limitReviewTags() {
  const boxes = nodes("#review-tag-list input");
  const full = boxes.filter(box => box.checked).length >= 5;
  for (const box of boxes) box.disabled = full && !box.checked;
}

async function saveReview(event) {
  event.preventDefault();
  if (reviewId === null) return;
  const payload = {tags:nodes("#review-tag-list input").filter(box=>box.checked).map(box=>box.value),
    note:$("review-note").value};
  $("review-save").disabled = true;
  try {
    const saved = await post("/api/positions/"+reviewId+"/journal",payload);
    const trade = findClosedTrade(saved.id);
    if (trade) Object.assign(trade,{journal_tags:saved.journal_tags, journal_note:saved.journal_note});
    $("trade-review").close();
    renderJournal();
    notify("Trade review saved");
  } catch (error) {
    const message = $("review-error");
    message.textContent = error.message;
    message.hidden = false;
  } finally {
    $("review-save").disabled = false;
  }
}

// Phase 14D: seasons, all-time journal and the what-if lab.
let tradeScope = "season";
let allTrades = null;
let allTradesAt = 0;
let whatIf = {lookback: 30, result: null, busy: false};

function journalTrades() {
  return tradeScope === "all" && allTrades ? allTrades : list(snapshot?.closed_positions);
}

function findClosedTrade(id) {
  return list(snapshot?.closed_positions).find(row => row.id === id) ?? list(allTrades).find(row => row.id === id);
}

async function loadAllTrades(force = false) {
  if (!force && allTrades && Date.now() - allTradesAt < 30000) return;
  try {
    const response = await fetch("/api/journal/trades?scope=all");
    const body = await response.json();
    if (!response.ok) throw Error(body?.error || "HTTP " + response.status);
    allTrades = list(body.trades);
    allTradesAt = Date.now();
  } catch (error) {
    notify("Couldn't load all-time trades: " + error.message, true);
    tradeScope = "season";
  }
  renderJournal();
}

function seasonName(season) {
  return season ? season.name : "—";
}

function renderSeasons() {
  const season = snapshot.active_season;
  const label = $("season-label");
  label.hidden = !season || season.season_number <= 1;
  label.textContent = season ? "Season " + season.season_number : "";
  text("scope-season", season ? "Current Season (Season " + season.season_number + ")" : "Current Season");
  selected("[data-trade-scope]", "tradeScope", tradeScope);
  text("season-name", seasonName(season));
  text("season-start", season ? stamp(season.started_ts_ms) : "—");
  text("season-balance", season ? usd(season.starting_balance_usd) : "—");
  const busy = list(snapshot.open_positions).length > 0
    || list(snapshot.proposals).some(row => row.status === "APPROVED");
  $("season-new").disabled = !season || busy;
  text("season-help", !season ? "Seasons start after the engine applies the latest database update."
    : busy ? "Close every open trade and let queued orders finish before starting a new season."
    : "Archives this season's results and starts a fresh paper balance. Past trades stay in the Journal under All-Time.");
  const past = list(snapshot.seasons).filter(row => row.ended_ts_ms !== null);
  $("past-seasons").hidden = list(snapshot.seasons).length < 2;
  table("seasons-body", past, row => [row.name, [stamp(row.started_ts_ms).slice(0, 10) + " to " + stamp(row.ended_ts_ms).slice(0, 10), "mono"],
    [usd(row.starting_balance_usd), "num"], [usd(row.ending_equity_usd), "num"],
    [usd(row.net_pnl_usd, true), "num " + tone(row.net_pnl_usd)], [number(row.trades_closed, 0), "num"],
    [percent(row.win_rate_pct), "num"], [number(row.profit_factor), "num"], [percent(row.max_drawdown_pct), "num"]],
    9, "No past seasons");
}

function openSeasonDialog() {
  const season = snapshot?.active_season;
  if (!season) return;
  $("season-input-name").value = "Season " + (season.season_number + 1);
  $("season-input-balance").value = season.starting_balance_usd;
  $("season-input-note").value = "";
  text("season-error", "");
  $("season-dialog").showModal();
}

async function submitSeason(event) {
  event.preventDefault();
  const payload = {name: $("season-input-name").value.trim(), starting_balance_usd: $("season-input-balance").valueAsNumber,
    note: $("season-input-note").value};
  if (!payload.name || !(payload.starting_balance_usd >= 100 && payload.starting_balance_usd <= 1e7)) {
    return text("season-error", "Enter a name and a starting balance from $100 to $10,000,000.");
  }
  if (!await confirmAction("Archive " + seasonName(snapshot.active_season) + "?", "Its results are saved and the desk "
    + "starts " + payload.name + " with " + usd(payload.starting_balance_usd) + " on Manual Review.", "Start Season", true)) return;
  $("season-confirm").disabled = true;
  try {
    const result = await post("/api/seasons/reset", payload);
    $("season-dialog").close();
    allTrades = null;
    notify(result.active_season.name + " started. " + result.archived_season.name + " is archived.");
    await refresh();
  } catch (error) {
    text("season-error", error.message);
  } finally {
    $("season-confirm").disabled = false;
  }
}

function whatIfPayload() {
  const pressed = name => nodes(`[data-whatif-${name}][aria-pressed="true"]`).map(button => button.dataset["whatif" + name[0].toUpperCase() + name.slice(1)]);
  return {min_score: $("whatif-score").valueAsNumber || 0, triggers: pressed("trigger"), asset_classes: pressed("asset"),
    exclude_gap_warning: $("whatif-gap").checked, exclude_event_risk: $("whatif-event").checked,
    lookback_days: whatIf.lookback === "all" ? null : Number(whatIf.lookback)};
}

function signed(value, digits = 2, suffix = "") {
  return Number.isFinite(value) ? (value > 0 ? "+" : "") + number(value, digits) + suffix : "—";
}

async function runWhatIf(event) {
  event?.preventDefault();
  if (whatIf.busy) return;
  whatIf.busy = true;
  $("whatif-run").disabled = true;
  text("whatif-message", "Running…");
  try {
    whatIf.result = await post("/api/calibration/simulate", whatIfPayload());
    text("whatif-message", "");
  } catch (error) {
    whatIf.result = null;
    text("whatif-message", error.message);
  } finally {
    whatIf.busy = false;
    $("whatif-run").disabled = false;
    renderWhatIf();
  }
}

function renderWhatIf() {
  const result = whatIf.result;
  $("whatif-results").hidden = $("whatif-triggers").hidden = !result;
  $("whatif-apply").disabled = !result;
  const sample = $("whatif-sample");
  sample.textContent = result ? (result.low_sample ? "Low sample (" + result.resolved_count + " under 30)"
    : result.resolved_count + " resolved ideas") : "";
  sample.className = "meta " + (result?.low_sample ? "amber-text" : "");
  if (!result) return;
  const base = result.baseline;
  const rows = [
    ["Matched ideas", number(result.matched_total, 0), number(base.matched_total, 0), signed(result.matched_total - base.matched_total, 0)],
    ["Resolved ideas", number(result.resolved_count, 0), number(base.resolved_count, 0), signed(result.resolved_count - base.resolved_count, 0)],
    ["Target hit", percent(result.target_hit_rate_pct), percent(base.target_hit_rate_pct), signed(result.delta_vs_baseline.target_hit_rate_pct, 1, " pts")],
    ["Avg net R", signed(result.avg_net_r, 2, "R"), signed(base.avg_net_r, 2, "R"), signed(result.delta_vs_baseline.avg_net_r, 2, "R")],
    ["Est. return at " + number(result.filters.risk_per_trade_pct, 1) + "% risk", signed(result.hypothetical_return_pct, 1, "%"),
      signed(base.hypothetical_return_pct, 1, "%"), signed(result.delta_vs_baseline.hypothetical_return_pct, 1, " pts")],
    ["Worst loss streak", number(result.max_consecutive_losses, 0), number(base.max_consecutive_losses, 0),
      signed(result.max_consecutive_losses - base.max_consecutive_losses, 0)],
    ["Avg best / worst move", percent(result.avg_mfe_pct, true) + " / " + percent(result.avg_mae_pct, true),
      percent(base.avg_mfe_pct, true) + " / " + percent(base.avg_mae_pct, true), ""],
  ];
  table("whatif-body", rows, row => [row[0], [row[1], "num"], [row[2], "num"], [row[3], "num"]], 4, "No ideas");
  const triggers = Object.entries(result.by_trigger ?? {});
  table("whatif-trigger-body", triggers, ([key, row]) => [ideaName(key), [row.resolved_count + " / " + row.matched_total, "num"],
    [percent(row.target_hit_rate_pct), "num"], [signed(row.avg_net_r, 2, "R"), "num"], [signed(row.total_net_r, 2, "R"), "num"],
    [row.low_sample ? "Low sample" : "", row.low_sample ? "amber-text" : ""]], 6, "No matching ideas");
}

function applyWhatIf() {
  const result = whatIf.result;
  if (!result) return;
  showView("settings");
  $("min-score").value = Math.round(result.filters.min_score);
  $("min-score-range").value = Math.round(result.filters.min_score);
  $("gap-chase").checked = !result.filters.exclude_gap_warning;
  updateEngineDraft();
  notify("Draft thresholds filled in Settings. Review them, then Save Engine Controls.");
}

let paperPerformanceAt = 0;
let paperPerformanceLoading = false;

function renderPaperPerformance(report) {
  const observed = report.observed;
  const frozen = report.baseline;
  const prospective = report.prospective;
  $("paper-performance-card").hidden = !(observed || frozen);
  $("freeze-performance").disabled = !observed?.segments.length;
  const key = row => JSON.stringify([row.origin, row.trigger, row.asset_class, row.direction]);
  const reference = new Map(list(frozen?.segments).map(row => [key(row),row.metrics?.avg_net_r]));
  const windows = [["Observed",observed],["Frozen baseline",frozen],["Prospective",prospective]];
  const rows = windows.flatMap(([window, data]) => list(data?.segments).map(row => ({window, ...row})));
  text("paper-performance-status", frozen
    ? "Frozen " + stamp(frozen.through_ms) + ". Prospective trades opened after that time. Rates require " + report.min_trades + " trades per segment."
    : "Recorded paper results. Rates require " + report.min_trades + " trades per segment.");
  table("paper-performance-body", rows, row => {
    const m = row.metrics;
    const baselineR = reference.get(key(row));
    const delta = row.window === "Prospective" && Number.isFinite(baselineR) && Number.isFinite(m?.avg_net_r)
      ? number(m.avg_net_r - baselineR,2) + "R" : "—";
    return [row.window, row.origin === "AUTO" ? "AUTO" : "Manual",
      [ideaName(row.trigger) + " · " + ideaName(row.asset_class) + " · " + ideaName(row.direction),"performance-setup"],
      [stamp(row.first_open_ms) + " – " + stamp(row.last_close_ms),"performance-coverage"],
      [number(row.count,0),"num"], [usd(m?.gross_usd,true),"num"], [usd(m?.fees_usd),"num"],
      [usd(m?.funding_usd,true),"num"], [usd(m?.net_usd,true),"num"],
      [usd(m?.closed_trade_drawdown_usd),"num"],
      [Number.isFinite(m?.avg_net_r) ? number(m.avg_net_r,2) + "R (" + m.measured_r_count + ")" : "—","num"],
      [Number.isFinite(m?.avg_depth_slippage_bps)
        ? number(m.avg_depth_slippage_bps,1) + " bps (" + m.depth_slippage_count + ")" : "—","num"],
      [delta,"num"]];
  }, 13, "No closed AUTO or manually approved trades in this window");
}

async function loadPaperPerformance() {
  if (paperPerformanceLoading || Date.now() - paperPerformanceAt < 30000) return;
  paperPerformanceLoading = true;
  paperPerformanceAt = Date.now();
  try {
    const response = await fetch("/api/journal/performance", {cache:"no-store"});
    if (!response.ok) throw Error("Performance report unavailable");
    renderPaperPerformance(await response.json());
  } catch (error) {
    $("freeze-performance").disabled = true;
    text("paper-performance-status", error.message);
  } finally { paperPerformanceLoading = false; }
}

$("freeze-performance").onclick = async () => {
  if (!await confirmAction("Freeze the paper baseline?", "Future comparisons use trades opened after this point.", "Freeze Baseline")) return;
  $("freeze-performance").disabled = true;
  try {
    renderPaperPerformance(await post("/api/journal/performance/freeze", {}));
    notify("Paper baseline frozen");
  } catch (error) {
    notify(error.message, true);
    paperPerformanceAt = 0;
    await loadPaperPerformance();
  }
};

function renderJournal() {
  loadPaperPerformance();
  renderSeasons();
  if (tradeScope === "all" && Date.now() - allTradesAt > 30000) loadAllTrades();
  const trades = journalTrades();
  const allTime = tradeScope === "all" && allTrades;
  const score = snapshot.account?.scorecard;
  const sum = key => trades.length ? trades.reduce((v,t) => v + (t[key] ?? 0),0) : (score?.trades_total === 0 ? 0 : null);
  $("closed-summary").replaceChildren(summary(allTime ? "All-time closed" : "Total closed",
      number(allTime ? trades.length : score?.trades_total,0)),
    summary(allTime ? "All-time net P&L" : "Total net P&L", usd(allTime ? sum("net_pnl_usd") : score?.net_pnl_total_usd,true)),
    summary("Fees / funding · displayed trades", usd(sum("fees_usd"))+" / "+usd(sum("funding_usd"),true)));
  table("closed-body",trades,row=>[[stamp(row.closed_ts_ms),"mono"],
    [action("#"+row.id+" "+row.symbol,()=>openReview(row.id),"link-button mono"),"mono"],
    badge(row.direction,row.direction === "LONG" ? "emerald" : "rose"),
    row.exit_reason === "LIQUIDATION" ? badge("Liquidation", "rose") : row.exit_reason,
    [price(row.entry_price)+" / "+price(row.exit_price),"num"],tradeLeverage(row),
    [usd(row.fees_usd)+" / "+usd(row.funding_usd,true),"num"],
    [usd(row.net_pnl_usd,true),"num "+tone(row.net_pnl_usd)],
    [reviewSummary(row),"review-cell"]],9,"No closed paper trades");
  renderQuality();
  renderReadiness();
  renderCalibration();
  const outcomes = list(snapshot.outcome_summary);
  table("outcome-body", outcomes, row => [
    ({CATALYST:"News Catalysts", MOVER:"Crypto Movers"}[row.trigger_type] ?? ideaName(row.trigger_type)),
    {APPROVED:"Trades You Approved", REJECTED:"Ideas You Rejected", EXPIRED:"Ideas That Expired"}[row.decision],
    [row.resolved_count + " / " + row.count,"num"], [percent(row.target_hit_pct),"num"],
    [percent(row.stop_hit_pct),"num"], [percent(row.avg_4h_pct,true),"num"],
    [percent(row.avg_mfe_pct,true),"num"], [percent(row.avg_mae_pct,true),"num"],
  ], 8, "Collecting 24h data…");
  renderAudit();
  renderWatchdog();
  renderFidelity();
  renderGraduation();
  renderLearning();
  renderAttribution();
  if (snapshot.learning) loadAttribution();
  const health = list(snapshot.feed_health);
  const region = $("health-grid");
  text("health-summary",health.length ? health.filter(row=>row.status==="ok").length+" / "+health.length+" OK" : "—");
  if (!health.length) return empty(region,"No adapter health records");
  region.replaceChildren(...health.map(row => {
    const card = el("article","health");
    const head = el("div","head-group");
    head.append(el("strong","",row.adapter_name),
      badge((row.status ?? "UNKNOWN").toUpperCase(),{ ok:"emerald", degraded:"amber", error:"rose" }[row.status]));
    card.append(head,el("p","meta mono","Rows "+number(row.rows_written,0)+" · Errors "+number(row.error_count,0)),
      el("p","meta mono","Last OK "+stamp(row.last_ok_ts_ms)));
    if (row.last_error) card.append(el("p","meta "+(row.status==="error" ? "rose-text" : "amber-text"),row.last_error));
    return card;
  }));
}

function renderAudit() {
  const actor = $("audit-actor").value;
  const term = lower($("audit-search").value.trim());
  const rows = list(snapshot.audit_log).filter(row => (actor==="all" || row.actor===actor) &&
    lower([row.actor,row.event_type,row.entity_type,row.entity_id,row.summary].join(" ")).includes(term));
  text("audit-count",rows.length+" events");
  const root = $("audit-list");
  if (!rows.length) return empty(root,"No audit events match");
  root.replaceChildren(...rows.map(row => {
    const card = el("article","feed-item");
    const head = el("div","head-group");
    head.append(badge(row.actor,row.actor==="USER" ? "cyan" : ""), el("strong","mono",row.event_type),
      el("time","mono",stamp(row.ts_ms)));
    if (row.entity_id != null) head.append(el("span","meta mono",row.entity_type+" #"+row.entity_id));
    card.append(head,el("p","",row.summary));
    if (row.explain && row.explain !== row.summary) card.append(el("p","meta","Why: " + row.explain));
    return card;
  }));
}

let draftMode = null;
let engineDirty = false;
let engineBusy = false;
const currentSettings = () => snapshot?.settings;

function syncEngineInputs() {
  const state = currentSettings();
  if (!state) return;
  draftMode = state.execution_mode;
  $("min-score").value = state.auto_min_score;
  $("min-score-range").value = state.auto_min_score;
  $("max-auto").value = state.auto_max_daily_trades;
  $("gap-chase").checked = state.auto_allow_gap_chase;
  syncLearningInputs(state);
  syncRealismInputs(state);
  $("playbook-fields").hidden = !("risk_off_scale_factor" in state);
  if ("risk_off_scale_factor" in state) {
    $("risk-scaling").checked = state.regime_risk_scaling_enabled;
    $("risk-scale").value = String(state.risk_off_scale_factor);
  }
  if ("daily_loss_limit_pct" in state) {
    $("daily-loss-limit").value = state.daily_loss_limit_pct;
    $("weekly-loss-limit").value = state.weekly_loss_limit_pct;
    $("max-same-direction").value = state.max_same_direction_crypto;
  }
  selected("[data-mode]","mode",draftMode);
}

function defaultMargin() {
  return { leverage: snapshot?.settings?.default_leverage ?? 1, margin_mode: snapshot?.settings?.margin_mode ?? "CROSS" };
}

const leverageStops = [1, 3, 5, 10, 25, 50, 100];

function sliderPosition(leverage) {
  const end = leverageStops.findIndex(stop => stop >= leverage);
  if (end === 0) return 0;
  const start = leverageStops[end - 1];
  return Math.round(100 * (end - 1 + (leverage - start) / (leverageStops[end] - start)));
}

function sliderLeverage(position) {
  const segment = Math.min(Math.floor(position / 100), leverageStops.length - 2);
  const start = leverageStops[segment];
  return Math.round(start + (leverageStops[segment + 1] - start) * (position / 100 - segment));
}

function renderMarginForm(syncSlider = true) {
  const selected = document.querySelector('#margin-form input[name="margin-mode"]:checked').value;
  const value = $("margin-leverage").valueAsNumber;
  const valid = Number.isInteger(value) && value >= 1 && value <= 100;
  if (valid) {
    if (syncSlider) $("margin-range").value = sliderPosition(value);
    $("margin-range").setAttribute("aria-valuetext", value + "x");
  }
  text("margin-explanation", selected === "CROSS" ?
    "Available paper account equity backs this trade. Liquidation can use the balance available to cross trades." :
    "This trade uses its own margin. In the paper model, a loss on the trade is capped at that margin.");
  $("margin-risk").hidden = !(valid && value >= 10);
  text("margin-risk", "High leverage (" + value + "x). A smaller adverse price move can liquidate the trade. Set your stop before the liquidation level.");
  $("margin-confirm").disabled = !valid || marginBusy;
  $("margin-minus").disabled = value <= 1;
  $("margin-plus").disabled = value >= 100;
  for (const button of nodes("[data-leverage]")) button.setAttribute("aria-pressed", String(Number(button.dataset.leverage) === value));
}

function openMargin(context) {
  if (context === "ticket" && (manualOrder?.market ?? findProposal(ticketId)?.market_type) !== "perp") return;
  const draft = context === "ticket" ? ticketMargin : defaultMargin();
  marginContext = context;
  const radio = document.querySelector('#margin-form input[value="' + draft.margin_mode + '"]');
  radio.checked = true;
  $("margin-leverage").value = draft.leverage;
  $("margin-error").hidden = true;
  text("margin-confirm", context === "ticket" ? "Apply to Ticket" : "Save Default");
  renderMarginForm();
  radio.setAttribute("autofocus", "");
  $("margin-modal").showModal();
  radio.removeAttribute("autofocus");
}

function changeMarginLeverage(value, syncSlider = true) {
  $("margin-leverage").value = Math.max(1, Math.min(100, value || 1));
  renderMarginForm(syncSlider);
}

async function saveMargin(event) {
  event.preventDefault();
  if (marginBusy || !$("margin-form").reportValidity()) return;
  const value = $("margin-leverage").valueAsNumber;
  const mode = document.querySelector('#margin-form input[name="margin-mode"]:checked').value;
  if (marginContext === "ticket") {
    ticketMargin = {leverage:value, margin_mode:mode};
    $("margin-modal").close();
    renderTicket();
    return;
  }
  marginBusy = true;
  renderMarginForm();
  try {
    const saved = await post("/api/settings/mode", {default_leverage:value, margin_mode:mode});
    snapshot.settings = saved;
    $("margin-modal").close();
    renderSettings();
    notify("Paper trade defaults saved");
    await refresh();
  } catch (error) {
    $("margin-error").hidden = false;
    text("margin-error", error.message);
  } finally {
    marginBusy = false;
    renderMarginForm();
  }
}

const integrationKinds = {
  rss_feed:["RSS News Feed","news"], sec_edgar:["SEC EDGAR","news"],
  telegram:["Telegram","alerts"], webhook:["Webhook","alerts"],
  equity_watchlist:["Stock Watchlist","stocks"], mover_exclude:["Muted Mover","muted"],
  llm_provider:["Optional AI","ai"],
  binance_demo:["Binance Demo","venues"], alpaca_paper:["Alpaca Paper","venues"],
};
const VENUE_KINDS=["binance_demo","alpaca_paper"];
const indicatorGroups = [
  ["Momentum & Volume",["momentum","volume"]], ["Volatility & Stops",["volatility"]],
  ["Market Mood",["macro"]], ["News & Filings",["catalyst"]], ["Safety Guards",["risk_guard"]],
];
const parameterLabels = {
  min_move_pct:"Mover change (%)", equity_min_move_pct:"Stock change (%)", min_volume_ratio:"Volume ratio",
  exhaustion_cutoff:"Range cutoff (0–1)", atr_mult:"Stop ATR multiple", reward_risk:"Target-to-stop ratio",
  vix_caution:"VIX caution level", min_catalyst_score:"Minimum news score", gap_warn_pct:"Gap warning (%)",
  cooldown_hours:"Cooldown hours", window_minutes:"Window (minutes)", block_auto:"Pause automatic entries",
};
let integrationFilter="all";
let integrationEditor=null;
let integrationSaving=false;
let integrationSignature="";
let indicatorSignature="";
const integrationBusy=new Set();
const indicatorDrafts=new Map();
const indicatorBusy=new Set();

function flipSwitch(label, checked, changed) {
  const input=el("input","switch");
  input.type="checkbox";
  input.checked=checked;
  input.setAttribute("aria-label",label);
  input.addEventListener("change",()=>changed(input.checked));
  return input;
}

async function integrationAction(row, operation, payload) {
  if (integrationBusy.has(row.id)) return;
  integrationBusy.add(row.id);
  renderIntegrations();
  try {
    const result=await post("/api/integrations/"+row.id+"/"+operation,payload);
    if (operation==="test") notify(result.message,result.status!=="ok");
    else notify(operation==="delete" ? "Integration removed" : "Integration updated");
    await refresh();
  } catch(error) { notify(error.message,true); }
  finally { integrationBusy.delete(row.id); renderIntegrations(); }
}

function renderIntegrations() {
  const data=list(snapshot?.integrations);
  const signature=JSON.stringify([data,integrationFilter,[...integrationBusy]]);
  if (signature===integrationSignature) return;
  integrationSignature=signature;
  const rows=data.filter(row=>integrationFilter==="all" || integrationKinds[row.kind]?.[1]===integrationFilter);
  const root=$("integration-list");
  if (!rows.length) return empty(root,"No integrations in this group.");
  root.replaceChildren(...rows.map(row=>{
    const box=el("div","settings-entry");
    const info=el("div");
    const status={ok:"Connected",unconfigured:"Not Configured",error:"Error",degraded:"Check connection"}[row.last_status] || "Not tested";
    const tone={ok:"emerald",error:"rose",degraded:"amber"}[row.last_status] || "";
    const header=el("div","head-group");
    header.append(el("strong","",row.name),badge(integrationKinds[row.kind]?.[0] || row.kind),el("span","status "+tone,status));
    info.append(header);
    const detail=[row.config?.symbol,row.secret_preview,row.last_error].filter(Boolean).join(", ");
    if (detail) info.append(el("small","meta",detail));
    if (VENUE_KINDS.includes(row.kind)) info.append(el("small","meta lavender-text",
      "Demo and paper accounts only. Live order endpoints are blocked in code."));
    if (row.last_tested_ts_ms) {
      const time=el("time","meta","Tested " + duration(age(row.last_tested_ts_ms))+" ago");
      time.dataset.integrationTested=row.last_tested_ts_ms;
      info.append(time);
    }
    const controls=el("div","actions");
    const toggle=flipSwitch("Enable "+row.name,row.enabled,enabled=>integrationAction(row,"update",{enabled}));
    const test=action(row.kind==="llm_provider"||VENUE_KINDS.includes(row.kind) ? "Test Connection" : "Test",()=>integrationAction(row,"test",{}),"button");
    const edit=action("Edit",()=>openIntegration(row),"button");
    controls.append(toggle,test,edit);
    if (!row.built_in) controls.append(action("Remove",async()=>{
      if (await confirmAction("Remove integration?",row.name,"Remove",true)) await integrationAction(row,"delete",{});
    },"button danger"));
    for (const button of controls.children) button.disabled=integrationBusy.has(row.id);
    box.append(info,controls);
    return box;
  }));
}

function integrationFields() {
  const kind=$("integration-kind").value;
  const endpoint=kind==="rss_feed" || kind==="webhook";
  const symbol=kind==="equity_watchlist" || kind==="mover_exclude";
  const ai=kind==="llm_provider";
  const venue=VENUE_KINDS.includes(kind);
  const fields={url:endpoint,symbol,app:kind==="sec_edgar",email:kind==="sec_edgar",
    token:kind==="telegram",chat:kind==="telegram",base:ai,model:ai,key:ai,cap:ai,local:ai,enabled:ai,
    venuekey:venue,venuesecret:venue,
    clear:Boolean(integrationEditor)&&(endpoint||kind==="sec_edgar"||kind==="telegram"||ai||venue)};
  for (const [key,visible] of Object.entries(fields)) {
    $("integration-"+key+"-row").hidden=!visible;
    $("integration-"+key).disabled=!visible;
  }
  $("integration-url").required=endpoint&&!integrationEditor;
  $("integration-symbol").required=symbol;
  $("integration-base").required=$("integration-cap").required=ai;
  text("integration-editor-help",kind==="webhook" ? "The URL is kept private. Testing sends one paper-mode ping to this endpoint."
    : ai ? "When enabled, screened public headlines and SEC filing text are sent to this provider. Leave the API key blank to keep the saved key."
    : venue ? "Use keys from the demo or paper portal only. Keys are stored in the owner-only secrets file and never shown again. Leave blank to keep the saved keys."
    : integrationEditor&&fields.clear ? "Leave secret fields blank to keep the current values." : "");
}

function openIntegration(row=null) {
  integrationEditor=row;
  $("integration-form").reset();
  $("integration-kind-row").hidden=Boolean(row);
  $("integration-kind").value=row?.kind ?? "rss_feed";
  $("integration-name").value=row?.name ?? "";
  $("integration-symbol").value=row?.config?.symbol ?? "";
  $("integration-app").value=row?.config?.app_name ?? "SentinelEngine/1.0";
  $("integration-base").value=row?.config?.base_url ?? "https://openrouter.ai/api/v1";
  $("integration-model").value=row?.config?.model ?? "";
  $("integration-cap").value=row?.config?.max_calls_per_hour ?? 20;
  $("integration-local").checked=row?.config?.allow_local_gateway === true;
  $("integration-enabled").checked=row?.kind==="llm_provider" && row.enabled;
  $("integration-error").hidden=true;
  text("integration-title",row ? "Edit Integration" : "Add Integration");
  integrationFields();
  if (!$("integration-dialog").open) $("integration-dialog").showModal();
}

async function saveIntegration(event) {
  event.preventDefault();
  if (integrationSaving || !$("integration-form").reportValidity()) return;
  const kind=$("integration-kind").value;
  const row=integrationEditor;
  const value=key=>$("integration-"+key).value.trim();
  const payload={name:value("name")};
  const clear=row && $("integration-clear").checked;
  if (clear) payload.clear_secret=true;
  if (!row) payload.kind=kind;
  if (kind==="rss_feed" || kind==="webhook") {
    if (value("url")) payload.config={url:value("url")};
  } else if (kind==="equity_watchlist"||kind==="mover_exclude") {
    payload.config={symbol:value("symbol")};
  } else if (kind==="sec_edgar") {
    payload.config={app_name:value("app")};
    if (value("email")) payload.secret={contact_email:value("email")};
  } else if (kind==="llm_provider") {
    payload.config={base_url:value("base"),model:value("model"),
      allow_local_gateway:$("integration-local").checked,max_calls_per_hour:$("integration-cap").valueAsNumber};
    payload.enabled=$("integration-enabled").checked;
    if (value("key")) payload.secret=value("key");
  } else if (kind==="telegram"&&(value("token")||value("chat"))) {
    payload.secret={token:value("token"),chat_id:value("chat")};
  } else if (VENUE_KINDS.includes(kind)&&(value("venuekey")||value("venuesecret"))) {
    payload.secret={api_key:value("venuekey"),api_secret:value("venuesecret")};
  }
  integrationSaving=true;
  $("integration-save").disabled=true;
  $("integration-error").hidden=true;
  try {
    await post(row ? "/api/integrations/"+row.id+"/update" : "/api/integrations",payload);
    $("integration-dialog").close();
    $("integration-form").reset();
    notify("Integration saved");
    await refresh();
  } catch(error) {
    $("integration-error").hidden=false;
    text("integration-error",error.message);
  } finally {
    integrationSaving=false;
    $("integration-save").disabled=false;
  }
}

function indicatorRow(row) {
  const draft=indicatorDrafts.get(row.key) ?? {enabled:row.enabled,weight:row.weight,params:{...row.params}};
  const box=el("form","settings-entry");
  const info=el("div");
  info.append(el("strong","",row.label),el("small","meta",row.description));
  const controls=el("div","actions");
  const remember=()=>indicatorDrafts.set(row.key,draft);
  controls.append(flipSwitch("Active: "+row.label,draft.enabled,enabled=>{draft.enabled=enabled;remember();}));
  const inputFor=(label,current,changed,min,max)=>{
    const wrapper=el("label","form-row meta",label);
    const input=el("input");
    input.type="number";input.value=current;input.step="any";input.required=true;
    if (min!=null) input.min=min;
    if (max!=null) input.max=max;
    input.addEventListener("input",()=>{changed(input.valueAsNumber);remember();});
    wrapper.append(input);
    return wrapper;
  };
  if (!["risk_guard","volatility"].includes(row.category)) controls.append(inputFor("Weight",draft.weight,n=>draft.weight=n,0,100));
  for (const [key,setting] of Object.entries(draft.params)) {
    const label=parameterLabels[key] || key;
    if (typeof setting==="boolean") {
      const field=el("label","toggle-row meta",label);
      field.prepend(flipSwitch(label,setting,enabled=>{draft.params[key]=enabled;remember();}));
      controls.append(field);
    } else {
      const input=inputFor(label,setting,n=>draft.params[key]=n);
      if (key==="window_minutes") Object.assign(input.querySelector("input"),{min:1,max:120,step:1});
      controls.append(input);
    }
  }
  const submit=el("button","button","Save");
  submit.type="submit";
  submit.disabled=indicatorBusy.has(row.key);
  controls.append(submit);
  box.append(info,controls);
  box.addEventListener("submit",async event=>{
    event.preventDefault();
    if (indicatorBusy.has(row.key) || !box.reportValidity()) return;
    indicatorBusy.add(row.key);
    submit.disabled=true;
    try {
      await post("/api/indicators/"+row.key+"/update",draft);
      indicatorDrafts.delete(row.key);
      notify("Indicator saved");
      await refresh();
    } catch(error) { notify(error.message,true); }
    finally { indicatorBusy.delete(row.key);submit.disabled=false; }
  });
  return box;
}

function renderIndicators() {
  const rows=list(snapshot?.indicators);
  const signature=JSON.stringify(rows);
  if (signature===indicatorSignature) return;
  indicatorSignature=signature;
  const root=$("indicator-list");
  if (!rows.length) return empty(root,"Signal rules are unavailable.");
  const sections=indicatorGroups.flatMap(([heading,categories])=>{
    const filtered=rows.filter(row=>categories.includes(row.category));
    return filtered.length ? [el("h3","settings-group",heading),...filtered.map(indicatorRow)] : [];
  });
  root.replaceChildren(...sections);
}

function renderTicketIndicators(proposal) {
  const steps=list(proposal.indicator_breakdown).filter(step=>Number.isFinite(step.points)&&step.points>0);
  $("ticket-indicators").hidden=!steps.length;
  $("ticket-indicator-points").replaceChildren(...steps.map(step=>badge(step.label+" +"+step.points.toLocaleString("en-US",{maximumFractionDigits:4}))));
}

async function resetIndicators() {
  if (!await confirmAction("Reset signal rules?","All indicator weights, thresholds and switches will go back to their defaults.","Reset")) return;
  try {
    await post("/api/indicators/reset",{});
    indicatorDrafts.clear();
    indicatorSignature="";
    notify("Signal rules reset");
    await refresh();
    renderIndicators();
  } catch(error) { notify(error.message,true); }
}

$("integration-add").addEventListener("click",()=>openIntegration());
$("integration-kind").addEventListener("change",()=>{
  const kind=$("integration-kind").value;
  const singleton=["telegram","sec_edgar","llm_provider",...VENUE_KINDS].includes(kind)&&list(snapshot?.integrations).find(row=>row.kind===kind);
  if (singleton) openIntegration(singleton); else integrationFields();
});
$("integration-form").addEventListener("submit",saveIntegration);
for (const id of ["integration-close","integration-cancel"]) {
  $(id).addEventListener("click",()=>{if (!integrationSaving) $("integration-dialog").close();});
}
$("integration-dialog").addEventListener("cancel",event=>{if (integrationSaving) event.preventDefault();});
$("integration-dialog").addEventListener("close",()=>$("integration-form").reset());
for (const button of nodes("[data-integration-filter]")) {
  button.addEventListener("click",()=>{
    integrationFilter=button.dataset.integrationFilter;
    selected("[data-integration-filter]","integrationFilter",integrationFilter);
    renderIntegrations();
  });
}
$("indicator-reset").addEventListener("click",resetIndicators);
$("configure-indicators").addEventListener("click",()=>{
  showView("settings");
  $("indicator-settings").scrollIntoView({block:"start"});
});
function renderSettings() {
  renderSeasons();
  renderIntegrations();
  const commands = snapshot?.settings?.telegram_commands_enabled;
  $("telegram-commands").hidden = commands === undefined;
  if (document.activeElement !== $("telegram-commands")) $("telegram-commands").checked = Boolean(commands);
  $("telegram-commands").disabled = commands === undefined;
  renderIndicators();
  const state = currentSettings();
  $("engine-fields").disabled = !state || engineBusy;
  $("settings-margin").disabled = !state;
  const defaults = defaultMargin();
  text("settings-margin", marginName(defaults.margin_mode) + " · " + defaults.leverage + "x ▾");
  text("mode-description", {
    MANUAL:"You review each idea before it can open a paper trade.",
    AUTO:"Automatic paper trades use 1x. Choose leverage on a perpetual ticket you approve yourself.",
    PAUSED:"New entries wait. Stops and exits for open trades still run.",
  }[draftMode ?? state?.execution_mode] ?? "");
  text("mode-readiness", readinessText(snapshot.auto_readiness));
  $("save-engine").disabled = !engineDirty || engineBusy || !state;
  $("reset-engine").disabled = $("save-engine").disabled;
  globalBadge("dirty",engineBusy ? "Saving" : engineDirty ? "Unsaved changes" : state ? "Saved" : "Waiting for settings",
    engineDirty ? "amber" : "");
  if (state) {
    if (!engineDirty && !$("engine-form").contains(document.activeElement)) syncEngineInputs();
    const {auto_trades_today: used, auto_max_daily_trades: cap} = state;
    $("auto-meter").max = Math.max(1,cap);
    $("auto-meter").value = used;
    text("auto-usage",number(used,0)+" / "+number(cap,0)+" used today");
  }
  const account = snapshot.account;
  text("guard-start",usd(account?.starting_balance_usd));
  text("guard-dd",percent(account?.drawdown_pct));
  const limits = snapshot.settings ?? {};
  text("guard-day", lossLine(account?.daily_loss_pct, limits.daily_loss_limit_pct));
  text("guard-week", lossLine(account?.weekly_loss_pct, limits.weekly_loss_limit_pct));
  $("settings-flatten").disabled = !list(snapshot.open_positions).length;
  text("guard-state",account?.halted_ts_ms ? "Halted · "+stamp(account.halted_ts_ms)
    : Number.isFinite(account?.drawdown_pct) ? "Monitoring" : "—");
  renderDiagnostics();
}

function updateEngineDraft() {
  const state = currentSettings();
  if (!state) return;
  engineDirty = draftMode !== state.execution_mode || $("min-score").valueAsNumber !== state.auto_min_score
    || $("max-auto").valueAsNumber !== state.auto_max_daily_trades || $("gap-chase").checked !== state.auto_allow_gap_chase
    || ("daily_loss_limit_pct" in state && ($("daily-loss-limit").valueAsNumber !== state.daily_loss_limit_pct
      || $("weekly-loss-limit").valueAsNumber !== state.weekly_loss_limit_pct
      || $("max-same-direction").valueAsNumber !== state.max_same_direction_crypto))
    || ("risk_off_scale_factor" in state && ($("risk-scaling").checked !== state.regime_risk_scaling_enabled
      || Number($("risk-scale").value) !== state.risk_off_scale_factor))
    || learningDirty(state) || realismDirty(state);
  renderSettings();
}

async function saveEngine(event) {
  event.preventDefault();
  if (!engineDirty || engineBusy || !$("engine-form").reportValidity() || !currentSettings()) return;
  const payload = {execution_mode:draftMode, auto_min_score:$("min-score").valueAsNumber,
    auto_max_daily_trades:$("max-auto").valueAsNumber, auto_allow_gap_chase:$("gap-chase").checked};
  if ("daily_loss_limit_pct" in currentSettings()) Object.assign(payload, {
    daily_loss_limit_pct:$("daily-loss-limit").valueAsNumber, weekly_loss_limit_pct:$("weekly-loss-limit").valueAsNumber,
    max_same_direction_crypto:$("max-same-direction").valueAsNumber});
  if ("risk_off_scale_factor" in currentSettings()) Object.assign(payload, {
    regime_risk_scaling_enabled:$("risk-scaling").checked, risk_off_scale_factor:Number($("risk-scale").value)});
  if ("auto_self_improve_enabled" in currentSettings()) Object.assign(payload, learningPayload());
  if ("venue_mirror_mode" in currentSettings()) Object.assign(payload, realismPayload());
  if (payload.venue_mirror_mode === "SHADOW_MIRROR" && currentSettings().venue_mirror_mode !== "SHADOW_MIRROR"
      && !await confirmAction("Mirror trades to demo venues?", "New paper trades are copied to the enabled Binance Demo and "
        + "Alpaca Paper accounts with native stops and targets. Only demo and paper hosts can be reached.", "Turn On")) return;
  if (payload.auto_self_improve_enabled && payload.learning_apply_mode === "AUTO_APPLY"
      && !(currentSettings().auto_self_improve_enabled && currentSettings().learning_apply_mode === "AUTO_APPLY")
      && !await confirmAction("Let Sentinel apply learned changes itself?", "Each change is small and must pass a holdout check, "
        + "and losing changes roll back automatically. Paper only.", "Turn On")) return;
  if (payload.execution_mode === "AUTO" && currentSettings().execution_mode !== "AUTO") {
    const detail = "Minimum score: " + payload.auto_min_score + "\nDaily auto cap: " + payload.auto_max_daily_trades
      + "\nGap chasing: " + (payload.auto_allow_gap_chase ? "Allowed" : "Blocked");
    const readiness = snapshot.auto_readiness;
    const caution = readiness && !readiness.ready ? "\n\nThe readiness checks have not all passed:\n"
      + list(readiness.checks).filter(c=>!c.passed).map(c=>c.label+": "+c.detail).join("\n")
      + "\nYou can still enable AUTO. It stays paper only." : "";
    if (!await confirmAction("Enable automatic paper execution?",detail+(readiness?.ready ? "\n\n"+readinessText(readiness) : caution),"Enable AUTO")) return;
  }
  engineBusy = true;
  renderSettings();
  try {
    const saved = await post("/api/settings/mode",payload);
    snapshot.settings = saved;
    engineDirty = false;
    syncEngineInputs();
    renderGlobal();
    notify("Engine controls saved");
    await refresh();
  } catch (error) { notify("Save failed · " + error.message,true); }
  finally { engineBusy=false;renderSettings(); }
}

function readPreferences() {
  try {
    const value = JSON.parse(localStorage.getItem(PAGE)) || {};
    return { zone: value.zone === "PKT" ? "PKT" : "UTC", density: value.density === "compact" ? "compact" : "comfortable",
      stale: Number.isInteger(value.stale) && value.stale>=1 && value.stale<=600 ? value.stale : 15,
      chime: value.chime===true, notification: value.notification===true };
  } catch { return {...fallbackPreferences}; }
}

function applyPreferences() {
  $("pref-zone").value=preferences.zone;
  $("pref-density").value=preferences.density;
  $("pref-stale").value=preferences.stale;
  $("pref-chime").checked=preferences.chime;
  $("pref-notification").checked=preferences.notification;
  document.body.dataset.density=preferences.density;
  tick();
  renderView();
}

function savePreferences(change) {
  Object.assign(preferences,change);
  try { localStorage.setItem(PAGE,JSON.stringify(preferences)); }
  catch { notify("Preferences apply until this page closes"); }
  applyPreferences();
}

async function chime() {
  if (!await unlockSound()) return false;
  const oscillator = sound.createOscillator();
  const gain = sound.createGain();
  const time = sound.currentTime;
  oscillator.type = "sine";
  oscillator.frequency.setValueAtTime(620,time);
  oscillator.frequency.setValueAtTime(780,time+.11);
  gain.gain.setValueAtTime(.0001,time);
  gain.gain.exponentialRampToValueAtTime(.065,time+.025);
  gain.gain.exponentialRampToValueAtTime(.0001,time+.26);
  oscillator.connect(gain).connect(sound.destination);
  oscillator.start(time);
  oscillator.stop(time+.28);
  return true;
}

async function unlockSound() {
  const Audio = window.AudioContext || window.webkitAudioContext;
  if (!Audio) return false;
  sound ??= new Audio();
  if (sound.state !== "running") await sound.resume();
  return sound.state === "running";
}

let seenProposals;
function detectProposals(rows) {
  if (!seenProposals) {
    seenProposals = new Set(rows.map(row=>row.id));
    return;
  }
  const added = rows.filter(row => row.status==="PENDING" && !seenProposals.has(row.id));
  rows.forEach(row => seenProposals.add(row.id));
  if (!added.length) return;
  if (preferences.chime) chime().catch(()=>{});
  if (preferences.notification && "Notification" in window && Notification.permission==="granted") {
    try {
      for (const row of added) new Notification("New paper proposal",{body:row.symbol+" "+row.direction});
    } catch { /* The browser may disable notifications for the current window. */ }
  }
}

function csvCell(value) {
  if (value === undefined || value === null) return '""';
  const raw = typeof value === "object" ? JSON.stringify(value) : String(value);
  const quoted = typeof value === "string" && /^(?:\s*[=+\-@]|[\t\r\n])/.test(raw) ? "'"+raw : raw;
  return '"'+quoted.replaceAll('"','""')+'"';
}

function downloadCSV(kind) {
  if (!snapshot) return notify("No snapshot available to export",true);
  const exports = {
    closed:[list(snapshot.closed_positions).map(row=>({...row,journal_tags:list(row.journal_tags).join("; ")})),
      ["id","symbol","direction","opened_ts_ms","closed_ts_ms","qty","entry_price","exit_price","margin_mode","leverage","margin_used_usd",
      "exit_reason","gross_pnl_usd","fees_usd","funding_usd","net_pnl_usd","approval_to_fill_ms","ref_to_fill_drift_bps",
      "entry_quote_source","entry_quote_age_ms","journal_tags","journal_note"]],
    proposals:[list(snapshot.proposals).filter(row=>row.status!=="PENDING"),
      ["id","status","execution_origin","symbol","asset_class","direction","trigger_type","composite_score","created_ts_ms",
        "decided_ts_ms","ref_price","stop_loss","take_profit","headline","rationale","decision_note","position_id"]],
    audit:[list(snapshot.audit_log),["id","ts_ms","actor","event_type","entity_type","entity_id","summary","details"]],
  };
  const [rows,fields]=exports[kind];
  const content=[fields,...rows.map(row=>fields.map(key=>row[key]))].map(row=>row.map(csvCell).join(",")).join("\r\n");
  const url=URL.createObjectURL(new Blob(["\uFEFF"+content+"\r\n"],{type:"text/csv;charset=utf-8"}));
  const link=document.createElement("a");
  link.href=url;link.download="sentinel-"+kind+".csv";
  link.click();
  setTimeout(()=>URL.revokeObjectURL(url),10000);
}

for (const button of nodes("[data-tab]")) button.addEventListener("click",()=>showView(button.dataset.tab));
for (const button of nodes("[data-jump]")) button.addEventListener("click",()=> {
  showView(button.dataset.jump);
  $("tab-"+button.dataset.jump).focus();
});
window.addEventListener("hashchange",()=>showView(location.hash.slice(1),false));
document.querySelector(".pill-nav").addEventListener("keydown",event=>{
  const order = viewNames.indexOf(activeView);
  const next = {ArrowLeft:(order+4)%5,ArrowRight:(order+1)%5,Home:0,End:4}[event.key];
  if (next === undefined) return;
  event.preventDefault();
  showView(viewNames[next]);
  $("tab-"+activeView).focus();
});
document.addEventListener("keydown",event=>{
  // Let the browser dismiss the topmost modal before handling ticket or desk shortcuts.
  if ($("margin-modal").open || $("integration-dialog").open || $("manage-position-drawer").open) return;
  if (event.key === "Escape" && $("order-ticket").open) {
    event.preventDefault();
    $("order-ticket").close();
    return;
  }
  if (event.key === "Escape" && $("confirm-dialog").open) {
    event.preventDefault();
    $("confirm-dialog").close("cancel");
    return;
  }
  if (event.altKey || event.ctrlKey || event.metaKey || event.shiftKey || $("confirm-dialog").open || $("order-ticket").open
      || $("trade-review").open || $("season-dialog").open || $("alert-dialog").open || $("command-palette").open || event.target.closest?.("input,textarea,select,[contenteditable=true]")) return;
  if (/^[1-5]$/.test(event.key)) {
    event.preventDefault();
    showView(viewNames[Number(event.key)-1]);
    $("tab-"+activeView).focus();
  } else if (event.key === "/") {
    const search = $("view-"+activeView).querySelector("[data-search]");
    if (search) { event.preventDefault();search.focus(); }
  } else if (lower(event.key) === "r") {
    event.preventDefault();
    refresh(true);
  }
});
window.addEventListener("resize",()=>{ if (snapshot && activeView==="desk") renderChart(); });

for (const button of nodes("[data-range]")) button.addEventListener("click",()=>{
  curveRange=button.dataset.range;
  selected("[data-range]","range",curveRange);
  if (snapshot) renderChart();
});
for (const button of nodes("[data-proposal-view]")) button.addEventListener("click",()=>{
  proposalView=button.dataset.proposalView;
  selected("[data-proposal-view]","proposalView",proposalView);
  if (snapshot) renderProposals();
});
for (const button of nodes("[data-proposal-filter]")) button.addEventListener("click",()=>{
  proposalFilter=button.dataset.proposalFilter;
  selected("[data-proposal-filter]","proposalFilter",proposalFilter);
  if (snapshot) renderProposals();
});
$("proposal-search").addEventListener("input",()=>{ if (snapshot) renderProposals(); });
$("proposal-sort").addEventListener("change",()=>{ if (snapshot) renderProposals(); });
$("proposal-grid").addEventListener("focusout",()=>setTimeout(()=>{
  if (snapshot && activeView==="proposals" && !$("proposal-grid").contains(document.activeElement)) renderProposals();
},0));
$("bulk-reject").addEventListener("click",bulkReject);
$("ticket-margin").addEventListener("click", () => openMargin("ticket"));
$("settings-margin").addEventListener("click", () => openMargin("settings"));
$("margin-form").addEventListener("submit", saveMargin);
$("margin-form").addEventListener("input", event => {
  if (event.target !== $("margin-range")) renderMarginForm();
});
$("margin-range").addEventListener("input", event => changeMarginLeverage(sliderLeverage(event.target.valueAsNumber), false));
$("margin-range").addEventListener("change", () => renderMarginForm());
$("margin-range").addEventListener("keydown", event => {
  const step = {ArrowLeft:-1, ArrowDown:-1, ArrowRight:1, ArrowUp:1}[event.key];
  if (step) {
    event.preventDefault();
    changeMarginLeverage(sliderLeverage(event.target.valueAsNumber) + step);
  }
});
$("margin-minus").addEventListener("click", () => changeMarginLeverage($("margin-leverage").valueAsNumber - 1));
$("margin-plus").addEventListener("click", () => changeMarginLeverage($("margin-leverage").valueAsNumber + 1));
for (const button of nodes("[data-leverage]")) {
  button.addEventListener("click", () => changeMarginLeverage(Number(button.dataset.leverage)));
}
for (const id of ["margin-close", "margin-cancel"]) {
  $(id).addEventListener("click", () => { if (!marginBusy) $("margin-modal").close(); });
}
$("margin-modal").addEventListener("cancel", event => { if (marginBusy) event.preventDefault(); });

$("manage-close").addEventListener("click",()=>$("manage-position-drawer").close());
$("manage-position-drawer").addEventListener("close",()=>{if (!$("manage-position-drawer").open) manageDraft=null;});
$("manage-form").addEventListener("input",renderManage);
$("manage-form").addEventListener("submit",event=>{
  event.preventDefault();
  if ($("manage-form").reportValidity()) saveProtection(protectionChanges());
});
$("manage-breakeven").addEventListener("click",()=>saveProtection({move_to_breakeven:true}));
$("manage-slice").addEventListener("click",()=>{
  const position=managedPosition();
  if (position) closePosition(position,manageDraft.pct);
});
for (const button of nodes("[data-close-pct]")) button.addEventListener("click",()=>{
  if (!manageDraft) return;
  manageDraft.pct=Number(button.dataset.closePct);
  renderManage();
});
for (const button of nodes("[data-trail-pct]")) button.addEventListener("click",()=>{
  $("manage-trail").value=button.dataset.trailPct;
  renderManage();
});

$("new-trade").addEventListener("click",()=>openManualTicket());
$("manual-symbol").addEventListener("input",updateManualInstrument);
$("manual-market").addEventListener("change",updateManualInstrument);
$("manual-fetch").addEventListener("click",()=>fetchTicketPrice());
for (const button of nodes("[data-manual-direction]")) {
  button.addEventListener("click",()=>{
    if (!manualOrder) return;
    manualOrder.direction=button.dataset.manualDirection;
    selected("[data-manual-direction]","manualDirection",manualOrder.direction);
    renderTicket();
  });
}
$("ticket-close").addEventListener("click",()=>$("order-ticket").close());
$("order-ticket").addEventListener("close",()=>{
  if (!$("order-ticket").open) {
    ticketId=null;
    manualOrder=null;
  }
});
for (const button of nodes("[data-sizing]")) {
  button.addEventListener("click", () => { updateTicketSizing(button.dataset.sizing); renderTicket(); });
}
for (const button of nodes("[data-entry]")) button.addEventListener("click",()=>{
  ticketEntry = button.dataset.entry;
  applyEntryType();
  if (ticketEntry !== "MARKET" && !($("ticket-entry").valueAsNumber > 0)) {
    const p = manualOrder ? null : findProposal(ticketId);
    const reference = manualOrder ? manualTicketQuote() ?? manualOrder.quote : null;
    const base = p?.ref_price ?? (reference ? (reference.bid + reference.ask) / 2 : NaN);
    const long = (manualOrder?.direction ?? p?.direction) === "LONG";
    const step = ticketEntry === "LIMIT" ? (long ? -0.01 : 0.01) : (long ? 0.01 : -0.01);
    if (Number.isFinite(base)) $("ticket-entry").value = Number((base * (1 + step)).toPrecision(6));
  }
  delete $("ticket-message").dataset.error;
  renderTicket();
});
for (const button of nodes("[data-tp1-slice]")) button.addEventListener("click",()=>{
  tp1Slice = Number(button.dataset.tp1Slice);
  selected("[data-tp1-slice]", "tp1Slice", button.dataset.tp1Slice);
  renderTicket();
});
$("ticket-form").addEventListener("input",()=>{
  delete $("ticket-message").dataset.error;
  renderTicket();
});
$("ticket-form").addEventListener("submit",async event=>{
  event.preventDefault();
  if (!renderTicket()) return;
  if (manualOrder) {
    const draft=manualOrder;
    draft.busy=true;
    renderTicket();
    try {
      const placed=await post("/api/orders/manual",{...ticketPayload(),symbol:draft.symbol,market_type:draft.market,
        direction:draft.direction,sizing_mode:ticketSizing,trailing_stop_pct:$("manual-trail").valueAsNumber || null,
        ...entryTerms()});
      if (manualOrder===draft) $("order-ticket").close();
      notify(placed.trigger_price ? (placed.order_type === "LIMIT" ? "Limit" : "Stop Entry") + " order #" + placed.id
        + " working at " + price(placed.trigger_price) : "Paper order #" + placed.id + " queued");
      await refresh();
    } catch(error) {
      if (manualOrder===draft) $("ticket-message").dataset.error=error.message;
    } finally {
      draft.busy=false;
      if (manualOrder===draft) renderTicket();
    }
    return;
  }
  const id=ticketId;
  if (await decideProposal(id,"approve",{...ticketPayload(),...entryTerms()}) && ticketId===id) $("order-ticket").close();
});
$("ticket-reject").addEventListener("click",async ()=>{
  const id=ticketId;
  if (await decideProposal(id,"reject",{note:$("ticket-note").value.trim()}) && ticketId===id) $("order-ticket").close();
});

for (const button of nodes("#equity-sort button")) button.addEventListener("click",()=>{
  const key=button.dataset.key;
  equitySort={key,ascending:equitySort.key===key ? !equitySort.ascending : key==="symbol" || key==="market_state"};
  if (snapshot) renderMarkets();
});
for (const button of nodes("[data-news-filter]")) button.addEventListener("click",()=>{
  newsFilter=button.dataset.newsFilter;
  selected("[data-news-filter]","newsFilter",newsFilter);
  if (snapshot) renderNews();
});
$("equity-search").addEventListener("input",()=>{
  marketFilter = null;
  if (snapshot) renderMarkets();
});
$("clear-market-filter").addEventListener("click",()=>{
  marketFilter = null;
  if (snapshot) renderMarkets();
});
$("mover-sort").addEventListener("change",()=>{ if (snapshot) renderMarkets(); });
$("news-search").addEventListener("input",()=>{ if (snapshot) renderNews(); });
$("audit-search").addEventListener("input",()=>{ if (snapshot) renderAudit(); });
$("audit-actor").addEventListener("change",()=>{ if (snapshot) renderAudit(); });

for (const button of nodes("[data-mode]")) button.addEventListener("click",()=>{
  draftMode=button.dataset.mode;
  selected("[data-mode]","mode",draftMode);
  updateEngineDraft();
});
$("min-score-range").addEventListener("input",()=>{
  $("min-score").value=$("min-score-range").value;
  updateEngineDraft();
});
$("min-score").addEventListener("input",()=>{
  if ($("min-score").validity.valid) $("min-score-range").value=$("min-score").value;
  updateEngineDraft();
});
$("max-auto").addEventListener("input",updateEngineDraft);
for (const id of ["daily-loss-limit","weekly-loss-limit","max-same-direction"]) $(id).addEventListener("input",updateEngineDraft);
for (const id of ["flatten-all","settings-flatten"]) $(id).addEventListener("click",flattenAll);
$("gap-chase").addEventListener("change",updateEngineDraft);
$("risk-scaling").addEventListener("change",updateEngineDraft);
$("risk-scale").addEventListener("change",updateEngineDraft);
$("engine-form").addEventListener("submit",saveEngine);
$("reset-engine").addEventListener("click",()=>{
  engineDirty=false;
  syncEngineInputs();
  renderSettings();
});

$("clock").addEventListener("click",()=>savePreferences({zone:preferences.zone==="UTC" ? "PKT" : "UTC"}));
$("pref-zone").addEventListener("change",event=>savePreferences({zone:event.target.value}));
$("pref-density").addEventListener("change",event=>savePreferences({density:event.target.value}));
$("pref-stale").addEventListener("change",event=>{
  if (!event.target.reportValidity() || !Number.isInteger(event.target.valueAsNumber)) return applyPreferences();
  savePreferences({stale:event.target.valueAsNumber});
});
$("pref-chime").addEventListener("change",event=>{
  if (event.target.checked) unlockSound().catch(()=>{});
  savePreferences({chime:event.target.checked});
});
$("test-chime").addEventListener("click",async ()=>{
  try { if (await chime()) notify("Test chime played"); }
  catch { notify("Audio unavailable in this browser",true); }
});
$("pref-notification").addEventListener("change",async event=>{
  if (!event.target.checked) return savePreferences({notification:false});
  try {
    const allowed="Notification" in window && await Notification.requestPermission()==="granted";
    savePreferences({notification:allowed});
    if (!allowed) notify("Browser notification permission was not granted",true);
  } catch {
    savePreferences({notification:false});
    notify("Browser notifications unavailable",true);
  }
});
for (const button of nodes("#funding-sort button")) button.addEventListener("click",()=>{
  const key = button.dataset.key;
  fundingSort = {key, ascending:fundingSort.key === key ? !fundingSort.ascending : key === "symbol" || key === "next_funding_ts_ms",
    magnitude:false};
  if (snapshot) renderFunding();
});
for (const button of nodes("[data-intel]")) button.addEventListener("click",()=>{
  intelView = button.dataset.intel;
  if (snapshot) renderIntel();
});
for (const button of nodes("[data-bench]")) button.addEventListener("click",()=>{
  const key = button.dataset.bench;
  if (benchOn.has(key)) benchOn.delete(key); else benchOn.add(key);
  button.setAttribute("aria-pressed", String(benchOn.has(key)));
  chartSignature = null;
  if (snapshot) renderChart();
});
$("palette-open").addEventListener("click",openPalette);
for (const button of nodes("[data-learning-mode]")) button.addEventListener("click",()=>{
  learningMode = button.dataset.learningMode;
  selected("[data-learning-mode]", "learningMode", learningMode);
  updateEngineDraft();
});
for (const id of ["learning-enabled","learning-cycle","learning-target"]) $(id).addEventListener("input",updateEngineDraft);
$("learning-enabled").addEventListener("change",updateEngineDraft);
$("learning-run").addEventListener("click",runLearningNow);
$("reconcile-run").addEventListener("click",runReconcile);
for (const button of nodes("[data-mirror-mode]")) button.addEventListener("click",()=>{
  mirrorMode = button.dataset.mirrorMode;
  selected("[data-mirror-mode]", "mirrorMode", mirrorMode);
  updateEngineDraft();
});
for (const id of ["realism-autopause","realism-depth","realism-divergence"]) {
  $(id).addEventListener("input",updateEngineDraft);
  $(id).addEventListener("change",updateEngineDraft);
}
$("proving-link").addEventListener("click",()=>{
  showView("journal");
  requestAnimationFrame(() => $("graduation-card").scrollIntoView({block:"start"}));
});
for (const button of nodes("[data-learn-tab]")) button.addEventListener("click",()=>{ learnTab = button.dataset.learnTab; renderLearning(); });
for (const button of nodes("[data-attr-scope]")) button.addEventListener("click",()=>{
  attribution.scope = button.dataset.attrScope;
  renderAttribution();
  loadAttribution(true);
});
for (const button of nodes("[data-attr-dim]")) button.addEventListener("click",()=>{ attribution.dimension = button.dataset.attrDim; renderAttribution(); });
for (const button of nodes("#attr-sort button")) button.addEventListener("click",()=>{
  const key = button.dataset.key;
  attribution.sort = {key, ascending:attribution.sort.key === key ? !attribution.sort.ascending : key === "bucket"};
  renderAttribution();
});
document.addEventListener("keydown",event=>{
  if ((event.ctrlKey || event.metaKey) && !event.altKey && lower(event.key) === "k") {
    event.preventDefault();
    if ($("command-palette").open) $("command-palette").close(); else openPalette();
  }
});
$("palette-input").addEventListener("input",()=>{ palette.index = 0; renderPalette(); });
$("palette-input").addEventListener("keydown",event=>{
  if (event.key === "ArrowDown" || event.key === "ArrowUp") {
    event.preventDefault();
    const count = palette.items.length;
    if (count) palette.index = (palette.index + (event.key === "ArrowDown" ? 1 : -1) + count) % count;
    highlightPalette();
  } else if (event.key === "Enter") {
    event.preventDefault();
    choosePalette(palette.index);
  } else if (event.key === "Backspace" && !$("palette-input").value && palette.mode) {
    event.preventDefault();
    palette.mode = null;
    renderPalette();
  }
});
$("watchdog-alerts").addEventListener("click",()=>{
  showView("journal");
  requestAnimationFrame(() => $("watchdog-card").scrollIntoView({block:"start"}));
});
for (const button of nodes("[data-trade-scope]")) button.addEventListener("click",()=>{
  tradeScope = button.dataset.tradeScope;
  if (tradeScope === "all") loadAllTrades(true); else renderJournal();
});
for (const button of nodes("[data-whatif-trigger],[data-whatif-asset]")) button.addEventListener("click",()=>{
  button.setAttribute("aria-pressed", String(button.getAttribute("aria-pressed") !== "true"));
});
for (const button of nodes("[data-whatif-lookback]")) button.addEventListener("click",()=>{
  whatIf.lookback = button.dataset.whatifLookback;
  selected("[data-whatif-lookback]", "whatifLookback", whatIf.lookback);
});
$("whatif-score-range").addEventListener("input",()=>{ $("whatif-score").value=$("whatif-score-range").value; });
$("whatif-score").addEventListener("input",()=>{ if ($("whatif-score").validity.valid) $("whatif-score-range").value=$("whatif-score").value; });
$("whatif-form").addEventListener("submit",runWhatIf);
$("whatif-apply").addEventListener("click",applyWhatIf);
$("season-new").addEventListener("click",openSeasonDialog);
$("alert-form").addEventListener("submit",submitAlert);
$("alert-cancel").addEventListener("click",()=>$("alert-dialog").close());
for (const button of nodes("[data-alert-condition]")) button.addEventListener("click",()=>{
  if (alertDraft) alertDraft.condition = button.dataset.alertCondition;
  selected("[data-alert-condition]", "alertCondition", button.dataset.alertCondition);
});
$("telegram-commands").addEventListener("change",toggleTelegramCommands);
$("season-cancel").addEventListener("click",()=>$("season-dialog").close());
$("season-form").addEventListener("submit",submitSeason);
for (const button of nodes("[data-chart-interval]")) button.addEventListener("click",()=>{
  const view = chartView[button.dataset.chartScope];
  view.interval = button.dataset.chartInterval;
  if (view.symbol) {
    view.key = chartKey(view.symbol, view.market, view.interval);
    loadCandles(view.symbol, view.market, view.interval);
    drawCandles(button.dataset.chartScope);
  }
});
for (const button of nodes("[data-calibration]")) button.addEventListener("click",()=>{
  calibrationView = button.dataset.calibration;
  if (snapshot) renderCalibration();
});
$("review-form").addEventListener("submit",saveReview);
for (const id of ["review-close","review-cancel"]) $(id).addEventListener("click",()=>$("trade-review").close());
$("trade-review").addEventListener("close",()=>{ reviewId = null; });
for (const button of nodes("[data-export]")) button.addEventListener("click",()=>downloadCSV(button.dataset.export));
document.addEventListener("visibilitychange", () => { if (!document.hidden) revalidate(); });
window.addEventListener("online", revalidate);
window.addEventListener("offline", renderFreshness);
$("stream-retry").addEventListener("click", retryStream);
$("force-sync").addEventListener("click",()=>refresh(true));

applyPreferences();
showView(viewNames.includes(location.hash.slice(1)) ? location.hash.slice(1) : "desk",false);
setInterval(() => { watchStream(); renderFreshness(); tick(); },1000);
connect();
