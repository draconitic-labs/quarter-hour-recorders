const invoke = window.wisp.invoke;

const minimizeButton = document.getElementById("minimize-button");
const maximizeButton = document.getElementById("maximize-button");
const closeButton = document.getElementById("close-button");
if (minimizeButton) minimizeButton.addEventListener("click", () => invoke("window_minimize"));
if (maximizeButton) maximizeButton.addEventListener("click", () => invoke("window_toggle_maximize"));
if (closeButton) closeButton.addEventListener("click", () => invoke("window_close"));
window.addEventListener("keydown", event => {
  if (event.key === "F11") {
    event.preventDefault();
    invoke("window_toggle_fullscreen");
  }
});
// The title bar: drag it to move the window, double-click it to maximize or restore.
document.addEventListener("mousedown", event => {
  if (event.button !== 0 || !event.target.hasAttribute("data-drag-region")) return;
  event.preventDefault();
  invoke(event.detail === 2 ? "window_toggle_maximize" : "window_drag");
});

const captureButton = document.getElementById("capture-button");
const sourceSearch = document.getElementById("source-search");
const groupButtons = new Map([
  ["btc", document.getElementById("group-btc")],
  ["solana", document.getElementById("group-solana")],
  ["eth", document.getElementById("group-eth")],
  ["hype", document.getElementById("group-hype")]
]);

const groupMeta = {
  btc: { label: "BITCOIN", color: "#f7931a" },
  solana: { label: "SOLANA", color: "#9945ff" },
  eth: { label: "ETHEREUM", color: "#627eea" },
  hype: { label: "HYPE", color: "#32e6c5" }
};

// market view tabs: one independent tab per market; graphs + source panel
// are filtered to the selected market only (recording toggles stay in the topbar)
let selectedGroup = "btc";
const marketTabs = Array.from(document.querySelectorAll(".market-tab"));
for (const tab of marketTabs) {
  tab.addEventListener("click", () => {
    selectedGroup = tab.dataset.group;
    for (const other of marketTabs) other.classList.toggle("active", other === tab);
    if (currentSnapshot) renderSources(currentSnapshot.sources || []);
  });
}

function visibleSources(sources) {
  return (sources || []).filter(source => source.group === selectedGroup);
}

const graphDefinitions = [
  {
    id: "official",
    canvas: document.getElementById("official-canvas"),
    legend: document.getElementById("official-legend"),
    range: document.getElementById("official-range"),
    window: document.getElementById("official-window"),
    categories: new Set(["official-displayed"]),
    unit: "probability",
    fixedMin: 0,
    fixedMax: 1
  },
  {
    id: "kalshi",
    canvas: document.getElementById("kalshi-canvas"),
    legend: document.getElementById("kalshi-legend"),
    range: document.getElementById("kalshi-range"),
    window: document.getElementById("kalshi-window"),
    categories: new Set(["kalshi-book", "prediction-market-event"]),
    unit: "probability",
    fixedMin: 0,
    fixedMax: 1
  },
  {
    id: "book",
    canvas: document.getElementById("book-canvas"),
    legend: document.getElementById("book-legend"),
    range: document.getElementById("book-range"),
    window: document.getElementById("book-window"),
    categories: new Set(["spot-order-book"]),
    unit: "usd"
  },
  {
    id: "vendor",
    canvas: document.getElementById("vendor-canvas"),
    legend: document.getElementById("vendor-legend"),
    range: document.getElementById("vendor-range"),
    window: document.getElementById("vendor-window"),
    categories: new Set(["leader-bbo", "official-reference", "slow-context"]),
    unit: "usd"
  }
];

const palette = [
  "#4CC9F0", "#F72585", "#B8F44C", "#FF9F1C", "#9B5DE5",
  "#00F5D4", "#F15BB5", "#FFD166", "#3A86FF", "#EF476F",
  "#8AC926", "#FB5607", "#A8DADC", "#C77DFF", "#06D6A0",
  "#FF6B6B", "#00BBF9", "#E9FF70", "#BDE0FE", "#F4A261",
  "#2EC4B6", "#FFBE0B", "#8338EC", "#90BE6D", "#F9844A",
  "#74C0FC", "#E5989B", "#43AA8B", "#F94144", "#A7C957"
];

const graphStates = new Map(graphDefinitions.map(definition => [
  definition.id,
  { axisMin: null, axisMax: null, windowMs: 60000, pointer: null, colors: new Map(), colorCursor: 0 }
]));

let currentSnapshot = null;
let busy = false;

const formatNumber = new Intl.NumberFormat("en-US");
const formatUsd = new Intl.NumberFormat("en-US", { maximumFractionDigits: 2, minimumFractionDigits: 2 });

async function poll() {
  try {
    currentSnapshot = await invoke("snapshot");
    renderSnapshot(currentSnapshot);
  } catch (error) {
    setNotice(`poll failed: ${error}`, true);
  }
  setTimeout(poll, 500);
}

async function command(name, args) {
  if (busy) return;
  busy = true;
  setButtonStates(true);
  try {
    currentSnapshot = await invoke(name, args);
    renderSnapshot(currentSnapshot);
    setNotice("command accepted");
  } catch (error) {
    setNotice(String(error), true);
  }
  busy = false;
  setButtonStates(false);
}

captureButton.addEventListener("click", () => {
  command(currentSnapshot && currentSnapshot.running ? "stop_capture" : "start_capture");
});

for (const [groupId, button] of groupButtons) {
  button.addEventListener("click", () => {
    const running = currentSnapshot && currentSnapshot.groups.find(group => group.id === groupId && group.running);
    command(running ? "stop_group" : "start_group", { groupId });
  });
}

sourceSearch.addEventListener("input", () => {
  if (currentSnapshot) renderSources(currentSnapshot.sources);
});

function setButtonStates(disabled) {
  captureButton.disabled = disabled;
  for (const button of groupButtons.values()) button.disabled = disabled;
}

function renderSnapshot(snapshot) {
  document.getElementById("capture-state").textContent = snapshot.running ? "RECORDING" : "READY";
  document.getElementById("session-id").textContent = snapshot.session_id || "NO SESSION";
  document.getElementById("total-frames").textContent = formatNumber.format(snapshot.total_frames || 0);
  document.getElementById("total-bytes").textContent = formatBytes(snapshot.total_bytes || 0);
  const runningGroups = (snapshot.groups || []).filter(group => group.running).length;
  document.getElementById("active-groups").textContent = `${runningGroups} / ${(snapshot.groups || []).length}`;
  document.getElementById("engine-status").textContent = snapshot.running ? "RUNNING" : "IDLE";
  document.getElementById("engine-dot").className = `status-dot ${snapshot.running ? "live" : ""}`;
  captureButton.textContent = snapshot.running ? "STOP" : "START";
  captureButton.classList.toggle("live", Boolean(snapshot.running));
  for (const [groupId, button] of groupButtons) {
    const group = (snapshot.groups || []).find(candidate => candidate.id === groupId);
    button.classList.toggle("on", Boolean(group && group.running));
    button.disabled = !snapshot.running && !(group && group.enabled);
  }
  renderSources(snapshot.sources || []);
  renderPlanned(snapshot.planned_sources || []);
}

function renderSources(sources) {
  const filter = sourceSearch.value.trim().toLowerCase();
  const visible = visibleSources(sources).filter(source =>
    !filter ||
    source.id.toLowerCase().includes(filter) ||
    source.label.toLowerCase().includes(filter) ||
    source.category.toLowerCase().includes(filter) ||
    source.group.toLowerCase().includes(filter));
  document.getElementById("source-count").textContent = String(visible.length);
  const priorCounts = new Map();
  for (const source of sources) priorCounts.set(source.id, source.frames);
  document.getElementById("source-list").innerHTML = visible.map(source => {
    const meta = groupMeta[source.group] || { label: source.group.toUpperCase(), color: "#708090" };
    const unit = source.unit;
    const value = source.last_value == null
      ? (unit === "event" ? "—" : "—")
      : formatGraphValue(source.last_value, unit);
    return `<article class="source" title="${escapeHtml(source.status_detail || "")}">
      <span class="source-swatch" style="background:${source.color || meta.color};box-shadow:0 0 7px ${source.color || meta.color}88"></span>
      <div>
        <div class="source-name">${escapeHtml(source.label)}</div>
        <div class="source-id">${escapeHtml(source.id)} · <span class="source-group-tag" style="color:${meta.color};border-color:${meta.color}44">${meta.label}</span></div>
        <div class="source-category">${escapeHtml(source.category)} · ${escapeHtml(source.protocol)} · ${formatBytes(source.bytes)}</div>
      </div>
      <div class="source-metrics">
        <div class="source-value">${value}</div>
        <div class="source-rate">${formatNumber.format(source.frames)} FRM</div>
        <span class="source-status ${source.status}">${escapeHtml(source.status)}</span>
      </div>
    </article>`;
  }).join("");
}

function renderPlanned(sources) {
  document.getElementById("planned-list").innerHTML = sources.map(source =>
    `<article class="planned"><strong>${escapeHtml(source.label)}</strong><p>${escapeHtml(source.reason_not_enabled)}</p></article>`
  ).join("");
}

function seriesKey(source, point) {
  return point.series_id || source.id;
}

function buildLines(definition, sources) {
  const lines = [];
  const state = graphStates.get(definition.id);
  for (const source of sources) {
    if (!definition.categories.has(source.category)) continue;
    for (const point of source.points) {
      const key = seriesKey(source, point);
      let entry = lines.find(line => line.key === key && line.source === source.id);
      if (!entry) {
        if (!state.colors.has(key)) {
          state.colors.set(key, palette[state.colorCursor % palette.length]);
          state.colorCursor += 1;
        }
        entry = { key, source: source.id, color: state.colors.get(key), points: [] };
        lines.push(entry);
      }
      entry.points.push({ t: point.receive_unix_ms, v: point.value });
    }
  }
  for (const line of lines) line.points.sort((a, b) => a.t - b.t);
  return lines;
}

function renderLegend(definition, lines, sources) {
  if (!lines.length) {
    definition.legend.innerHTML = `<span class="legend-empty">NO SERIES YET</span>`;
    return;
  }
  const latest = new Map();
  for (const line of lines) {
    const last = line.points[line.points.length - 1];
    if (last) latest.set(line.key, last.v);
  }
  const items = [...latest.entries()].slice(0, 40).map(([key, value]) => {
    const line = lines.find(candidate => candidate.key === key);
    return `<span class="legend-item" title="${escapeHtml(key)}">
      <span class="legend-swatch" style="background:${line.color}"></span>
      <span class="legend-label">${escapeHtml(key)}</span>
      <span class="legend-value">${formatGraphValue(value, definition.unit)}</span>
    </span>`;
  }).join("");
  definition.legend.innerHTML = items;
}

function drawGraph(definition, sources, nowMs) {
  const canvas = definition.canvas;
  const context = canvas.getContext("2d");
  const width = canvas.clientWidth || canvas.parentElement.clientWidth;
  const height = canvas.clientHeight || 238;
  const dpr = window.devicePixelRatio || 1;
  if (canvas.width !== Math.floor(width * dpr) || canvas.height !== Math.floor(height * dpr)) {
    canvas.width = Math.floor(width * dpr);
    canvas.height = Math.floor(height * dpr);
  }
  context.setTransform(dpr, 0, 0, dpr, 0, 0);
  context.clearRect(0, 0, width, height);
  const state = graphStates.get(definition.id);
  const lines = buildLines(definition, sources);
  renderLegend(definition, lines, sources);

  const allPoints = lines.flatMap(line => line.points);
  if (!allPoints.length) {
    definition.range.textContent = "WAITING FOR DATA";
    return;
  }
  const newest = Math.max(...allPoints.map(point => point.t));
  const oldest = Math.min(...allPoints.map(point => point.t));
  const density = allPoints.length / Math.max(1, newest - oldest);
  let windowMs = state.windowMs;
  if (newest - oldest > windowMs && density > 0.02) windowMs = Math.min(300000, (newest - oldest) * 1.1);
  state.windowMs = windowMs;
  definition.window.textContent = formatWindow(windowMs);
  const minT = nowMs - windowMs;
  const maxT = Math.max(nowMs, newest + 500);

  let minV = definition.fixedMin;
  let maxV = definition.fixedMax;
  if (minV === undefined || minV === null) {
    const values = allPoints.map(point => point.v);
    let lo = Math.min(...values);
    let hi = Math.max(...values);
    if (!Number.isFinite(lo) || !Number.isFinite(hi)) { lo = 0; hi = 1; }
    if (hi - lo < 1e-9) { lo -= 1; hi += 1; }
    const pad = (hi - lo) * 0.12;
    lo -= pad; hi += pad;
    state.axisMin = state.axisMin == null ? lo : state.axisMin * 0.9 + lo * 0.1;
    state.axisMax = state.axisMax == null ? hi : state.axisMax * 0.9 + hi * 0.1;
    minV = state.axisMin;
    maxV = state.axisMax;
    definition.range.textContent = `${formatAxisValue(minV, definition.unit, maxV - minV)} — ${formatAxisValue(maxV, definition.unit, maxV - minV)}`;
  } else {
    definition.range.textContent = "0% — 100%";
  }

  const padLeft = 64;
  const padRight = 14;
  const padTop = 10;
  const padBottom = 20;
  const plotWidth = width - padLeft - padRight;
  const plotHeight = height - padTop - padBottom;
  const xOf = t => padLeft + ((t - minT) / Math.max(1, maxT - minT)) * plotWidth;
  const yOf = v => padTop + (1 - (v - minV) / Math.max(1e-9, maxV - minV)) * plotHeight;

  // grid
  context.strokeStyle = "#141a20";
  context.fillStyle = "#52616e";
  context.font = "8px 'Cascadia Mono', Consolas, monospace";
  context.lineWidth = 1;
  for (let i = 0; i <= 4; i += 1) {
    const y = padTop + (plotHeight / 4) * i;
    context.beginPath();
    context.moveTo(padLeft, y);
    context.lineTo(width - padRight, y);
    context.stroke();
    const value = maxV - ((maxV - minV) / 4) * i;
    context.textAlign = "right";
    context.fillText(formatAxisValue(value, definition.unit, maxV - minV), padLeft - 8, y + 3);
  }
  for (let i = 0; i <= 6; i += 1) {
    const x = padLeft + (plotWidth / 6) * i;
    context.strokeStyle = "#10151a";
    context.beginPath();
    context.moveTo(x, padTop);
    context.lineTo(x, padTop + plotHeight);
    context.stroke();
    const t = minT + ((maxT - minT) / 6) * i;
    context.textAlign = "center";
    context.fillStyle = "#52616e";
    context.fillText(timeLabel(t, windowMs), x, height - 6);
  }

  // series
  for (const line of lines) {
    const points = line.points.filter(point => point.t >= minT - 5000);
    if (points.length === 0) continue;
    context.strokeStyle = line.color;
    context.lineWidth = 1.6;
    context.beginPath();
    points.forEach((point, index) => {
      const x = xOf(point.t);
      const y = yOf(point.v);
      if (index === 0) context.moveTo(x, y);
      else context.lineTo(x, y);
    });
    context.stroke();
    if (points.length === 1) {
      context.fillStyle = line.color;
      context.fillRect(xOf(points[0].t) - 1.5, yOf(points[0].v) - 1.5, 3, 3);
    }
  }
}

function animateGraphs() {
  const nowMs = Date.now();
  if (currentSnapshot) {
    const sources = visibleSources(currentSnapshot.sources);
    for (const definition of graphDefinitions) {
      drawGraph(definition, sources, nowMs);
    }
  }
  window.requestAnimationFrame(animateGraphs);
}

function formatGraphValue(value, unit) {
  if (!Number.isFinite(value)) return "—";
  if (unit === "usd") return `$${formatUsd.format(value)}`;
  if (unit === "probability") return `${(value * 100).toFixed(2)}%`;
  return "EVENT";
}

function formatAxisValue(value, unit, span) {
  if (unit === "probability") return `${Math.round(value * 100)}%`;
  const decimals = span < 1 ? 3 : span < 20 ? 2 : span < 200 ? 1 : 0;
  return `$${formatNumber.format(Number(value.toFixed(decimals)))}`;
}

function timeLabel(unixMs, windowMs) {
  const date = new Date(unixMs);
  const withMilliseconds = windowMs <= 30000;
  return date.toLocaleTimeString([], {
    hour12: false,
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    ...(withMilliseconds ? { fractionalSecondDigits: 1 } : {})
  });
}

function formatWindow(milliseconds) {
  const seconds = milliseconds / 1000;
  return seconds < 60 ? `${Math.round(seconds)} S WINDOW` : `${(seconds / 60).toFixed(1)} MIN WINDOW`;
}

function formatBytes(bytes) {
  const units = ["B", "KB", "MB", "GB", "TB"];
  let value = Number(bytes);
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit += 1;
  }
  return `${value.toFixed(unit === 0 ? 0 : value < 10 ? 2 : 1)} ${units[unit]}`;
}

function setNotice(message, error = false) {
  const element = document.getElementById("notice");
  element.textContent = message;
  element.style.color = error ? "#ff6677" : "#5e6d7a";
}

function escapeHtml(value) {
  return String(value).replace(/[&<>"']/g, character => ({
    "&": "&amp;",
    "<": "&lt;",
    ">": "&gt;",
    '"': "&quot;",
    "'": "&#039;"
  })[character]);
}

poll();
window.requestAnimationFrame(animateGraphs);
