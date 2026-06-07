/* ===========================================================================
 * Flink Outage Detector - professional live pipeline view.
 * Layered DAG with curved animated edges, category-styled nodes, click-to-tail
 * records, and two insight columns (events + per-component status).
 * ========================================================================= */

const CATEGORY_COLOR = {
  source:   "#26a69a",
  filter:   "#5c6bc0",
  window:   "#ab47bc",
  detector: "#ef6c00",
  sink:     "#78909c",
  other:    "#546e7a",
};
const SEV_COLOR  = { ok: "#2e7d32", info: "#1e88e5", watch: "#f9a825", warn: "#ef6c00", critical: "#c62828" };
const SEV_RANK   = { ok: 0, info: 1, watch: 2, warn: 3, critical: 4 };

const NODE_W = 168, NODE_H = 60, COL_GAP = 70, ROW_GAP = 26;
const MARGIN = { top: 40, right: 60, bottom: 40, left: 60 };

const svg = d3.select("#graph");
let gEdges, gParticles, gNodes;
let nodeById = new Map();
let edgePaths = new Map();     // "from->to" -> path DOM node
let layout = null;            // cached positions by id
let selectedTap = null;
let selectedModel = "all";
let selectedId = null;
let knownModels = [];
let dragMoved = false;
let latest = { events: [], status: [] };

function initSvg() {
  svg.selectAll("*").remove();
  const defs = svg.append("defs");
  defs.append("marker")
    .attr("id", "arrow").attr("viewBox", "0 -5 10 10")
    .attr("refX", 9).attr("refY", 0).attr("markerWidth", 7).attr("markerHeight", 7)
    .attr("orient", "auto")
    .append("path").attr("d", "M0,-4L9,0L0,4").attr("fill", "#3a4a5a");
  const f = defs.append("filter").attr("id", "shadow").attr("height", "150%");
  f.append("feDropShadow").attr("dx", 0).attr("dy", 2)
    .attr("stdDeviation", 3).attr("flood-color", "#000").attr("flood-opacity", 0.4);
  gEdges = svg.append("g").attr("class", "edges");
  gParticles = svg.append("g").attr("class", "particles");
  gNodes = svg.append("g").attr("class", "nodes");
  buildLegend();
}

function buildLegend() {
  const wrap = d3.select("#legend");
  wrap.selectAll("*").remove();
  Object.entries(CATEGORY_COLOR).filter(([k]) => k !== "other").forEach(([k, c]) => {
    const item = wrap.append("span").attr("class", "lg");
    item.append("span").attr("class", "sw").style("background", c);
    item.append("span").text(k);
  });
}

/* Longest-path layering -> tidy left-to-right columns. */
function computeLayout(vertices, edges) {
  const adj = new Map(vertices.map(v => [v.id, []]));
  const indeg = new Map(vertices.map(v => [v.id, 0]));
  edges.forEach(e => {
    if (adj.has(e.from)) adj.get(e.from).push(e.to);
    if (indeg.has(e.to)) indeg.set(e.to, indeg.get(e.to) + 1);
  });
  const depth = new Map(vertices.map(v => [v.id, 0]));
  let frontier = vertices.filter(v => indeg.get(v.id) === 0).map(v => v.id);
  const seen = new Set(frontier);
  while (frontier.length) {
    const next = [];
    frontier.forEach(id => (adj.get(id) || []).forEach(t => {
      depth.set(t, Math.max(depth.get(t), depth.get(id) + 1));
      if (!seen.has(t)) { seen.add(t); next.push(t); }
    }));
    frontier = next;
  }

  const byDepth = d3.group(vertices, v => depth.get(v.id));
  const maxDepth = Math.max(0, ...[...depth.values()]);
  const wrap = document.getElementById("graph-wrap");
  const width = wrap.clientWidth, height = wrap.clientHeight;
  svg.attr("width", width).attr("height", height);

  const colStep = NODE_W + COL_GAP;
  const totalW = (maxDepth) * colStep + NODE_W;
  const offsetX = Math.max(MARGIN.left, (width - totalW) / 2);

  const pos = new Map();
  for (let d = 0; d <= maxDepth; d++) {
    const col = (byDepth.get(d) || []).slice()
      .sort((a, b) => a.category.localeCompare(b.category) || a.display.localeCompare(b.display));
    const colH = col.length * NODE_H + (col.length - 1) * ROW_GAP;
    let y = Math.max(MARGIN.top, (height - colH) / 2) + NODE_H / 2;
    col.forEach(v => {
      pos.set(v.id, { x: offsetX + d * colStep + NODE_W / 2, y });
      y += NODE_H + ROW_GAP;
    });
  }
  return pos;
}

function edgePath(s, t) {
  const x1 = s.x + NODE_W / 2, y1 = s.y;
  const x2 = t.x - NODE_W / 2, y2 = t.y;
  const mx = (x1 + x2) / 2;
  return `M${x1},${y1} C${mx},${y1} ${mx},${y2} ${x2},${y2}`;
}

function nodeSeverity(v) {
  // Highest severity among insights that reference this component/model.
  let best = null;
  const name = v.display.toLowerCase();
  const scan = i => {
    if (i.text.toLowerCase().includes(name) ||
        (i.component && i.component === v.display)) {
      if (!best || SEV_RANK[i.sev] > SEV_RANK[best]) best = i.sev;
    }
  };
  latest.status.forEach(scan);
  latest.events.forEach(scan);
  return best;
}

function render(topology) {
  const vertices = topology.vertices || [];
  const edges = topology.edges || [];
  if (!vertices.length) return;
  nodeById = new Map(vertices.map(v => [v.id, v]));

  if (!layout) layout = computeLayout(vertices, edges);
  vertices.forEach(v => Object.assign(v, layout.get(v.id) || { x: 0, y: 0 }));

  // ---- edges ----
  const link = gEdges.selectAll("path").data(
    edges.filter(e => nodeById.has(e.from) && nodeById.has(e.to)),
    e => `${e.from}->${e.to}`);
  link.enter().append("path")
    .attr("fill", "none")
    .attr("marker-end", "url(#arrow)")
    .merge(link)
    .attr("d", e => edgePath(nodeById.get(e.from), nodeById.get(e.to)))
    .attr("class", e => nodeById.get(e.from).out > 0 ? "edge flowing" : "edge")
    .each(function (e) { edgePaths.set(`${e.from}->${e.to}`, this); });
  link.exit().remove();

  // ---- nodes ----
  const node = gNodes.selectAll("g.node").data(vertices, v => v.id);
  const enter = node.enter().append("g")
    .attr("class", "node")
    .call(makeDrag())
    .on("click", (_, v) => { if (!dragMoved) onNodeClick(v); });

  enter.append("rect").attr("class", "card")
    .attr("rx", 10).attr("ry", 10)
    .attr("x", -NODE_W / 2).attr("y", -NODE_H / 2)
    .attr("width", NODE_W).attr("height", NODE_H)
    .attr("filter", "url(#shadow)");
  enter.append("rect").attr("class", "accent")
    .attr("x", -NODE_W / 2).attr("y", -NODE_H / 2)
    .attr("width", 6).attr("height", NODE_H).attr("rx", 3);
  enter.append("circle").attr("class", "sevdot").attr("cx", NODE_W / 2 - 12).attr("cy", -NODE_H / 2 + 12).attr("r", 4);
  enter.append("text").attr("class", "t-title").attr("x", -NODE_W / 2 + 16).attr("y", -8);
  enter.append("text").attr("class", "t-desc").attr("x", -NODE_W / 2 + 16).attr("y", 8);
  enter.append("text").attr("class", "t-counts").attr("x", -NODE_W / 2 + 16).attr("y", 22);
  enter.append("title");

  const merged = enter.merge(node)
    .attr("transform", v => `translate(${v.x},${v.y})`)
    .classed("clickable", true)
    .classed("selected", v => v.id === selectedId);

  merged.select("rect.accent").attr("fill", v => CATEGORY_COLOR[v.category] || CATEGORY_COLOR.other);
  merged.select("circle.sevdot")
    .attr("fill", v => { const s = nodeSeverity(v); return s ? SEV_COLOR[s] : "#2b3947"; });
  merged.select("text.t-title").text(v => v.display);
  merged.select("text.t-desc").text(v => trunc(v.desc, 26));
  merged.select("text.t-counts").text(v => `in ${fmt(v.in)}  ·  out ${fmt(v.out)}`);
  merged.select("title").text(v => `${v.display}\n${v.desc}\nin ${fmt(v.in)} / out ${fmt(v.out)}`
    + (v.tap ? "\n(click to browse records · drag to move)" : "\n(click for status · drag to move)"));

  node.exit().remove();
}

/* ---- drag to reposition (positions persist across SSE updates) ---- */
function makeDrag() {
  return d3.drag()
    .on("start", function () { dragMoved = false; d3.select(this).raise().classed("dragging", true); })
    .on("drag", function (event, v) {
      dragMoved = true;
      v.x = event.x; v.y = event.y;
      const p = layout && layout.get(v.id);
      if (p) { p.x = event.x; p.y = event.y; }
      d3.select(this).attr("transform", `translate(${v.x},${v.y})`);
      updateEdgePositions();
    })
    .on("end", function () { d3.select(this).classed("dragging", false); });
}

function updateEdgePositions() {
  gEdges.selectAll("path").attr("d", e => {
    const s = nodeById.get(e.from), t = nodeById.get(e.to);
    return (s && t) ? edgePath(s, t) : null;
  });
}

function trunc(s, n) { s = s || ""; return s.length > n ? s.slice(0, n - 1) + "\u2026" : s; }
function fmt(n) { return (n || 0).toLocaleString(); }

/* ---- particle flow ---- */
function animateParticles() {
  const topo = window._topology;
  if (!topo) return;
  (topo.edges || []).forEach(e => {
    const src = nodeById.get(e.from);
    const path = edgePaths.get(`${e.from}->${e.to}`);
    if (!src || !path || !(src.out > 0)) return;
    const hot = src.rate > 0;
    const count = hot ? 2 : 1;
    const dur = hot ? 900 : 2400;
    const len = path.getTotalLength();
    for (let k = 0; k < count; k++) {
      const c = gParticles.append("circle").attr("class", hot ? "particle hot" : "particle").attr("r", hot ? 3.5 : 2.5);
      c.transition().delay(k * 200).duration(dur).ease(d3.easeLinear)
        .attrTween("transform", () => t => {
          const p = path.getPointAtLength(t * len);
          return `translate(${p.x},${p.y})`;
        })
        .on("end", () => c.remove());
    }
  });
}

/* ---- record browsing ---- */
function onNodeClick(v) {
  selectedId = v.id;
  gNodes.selectAll("g.node").classed("selected", n => n.id === selectedId);
  document.getElementById("panel-title").textContent = v.display;
  if (v.tap) {
    selectedTap = v.tap;
    document.getElementById("panel-sub").textContent = v.desc || "";
    refreshRecords();
  } else {
    selectedTap = null;
    showComponentInfo(v);
  }
}

function showComponentInfo(v) {
  document.getElementById("panel-sub").textContent = v.desc || "";
  document.getElementById("counts").textContent = `in ${fmt(v.in)} · out ${fmt(v.out)}`;
  const lines = (latest.status || []).filter(s => s.component === v.display);
  const ev = (latest.events || []).filter(e =>
    e.text.toLowerCase().includes(v.display.toLowerCase()));
  const body = [...lines.map(s => ({ sev: s.sev, text: s.text })),
                ...ev.map(e => ({ sev: e.sev, text: e.text }))];
  const html = body.length
    ? `<ul class="comp-info">${body.map(b =>
        `<li class="${b.sev}">${escapeHtml(b.text)}</li>`).join("")}</ul>`
    : '<em class="hint">No live insight for this component yet.</em>';
  document.getElementById("records").innerHTML = html;
}

function selectStream(tap, display) {
  const v = [...nodeById.values()].find(n => n.tap === tap);
  if (v) onNodeClick(v);
}

function refreshRecords() {
  if (!selectedTap) return;
  const q = selectedModel && selectedModel !== "all"
    ? "?model=" + encodeURIComponent(selectedModel) : "";
  fetch("/records/" + encodeURIComponent(selectedTap) + q)
    .then(r => r.json())
    .then(rows => renderRecordsTable(rows));
}

/* Field priority + formatting for the responsive records table. */
const COL_ORDER = [
  "ts", "modelDeploymentName", "model", "operationName", "durationMs", "p95Ms",
  "resultSignature", "success", "severity", "ratio", "errors", "total",
  "message", "correlationId",
];
const COL_LABEL = {
  ts: "Time", modelDeploymentName: "Model", model: "Model", operationName: "Operation",
  durationMs: "Duration", p95Ms: "p95", resultSignature: "Status", success: "OK",
  severity: "Severity", ratio: "Ratio", errors: "Errors", total: "Total",
  message: "Message", correlationId: "Correlation",
  eventTimeMs: "Event time", windowStart: "Window start", windowEnd: "Window end",
};
const TIME_COLS = new Set(["ts", "eventTimeMs", "windowStart", "windowEnd", "timestamp"]);
const MAX_COLS = 7;

// Persisted per-column widths (px). Survives re-renders + stream selection.
const colWidths = {};
const DEFAULT_COL_W = { ts: 150, eventTimeMs: 150, windowStart: 150, windowEnd: 150,
  timestamp: 150, message: 260, correlationId: 110, operationName: 150,
  modelDeploymentName: 120, model: 120 };
function colWidth(c) { return colWidths[c] || DEFAULT_COL_W[c] || 90; }

function fmtDateTime(v) {
  const n = Number(v);
  if (!isFinite(n) || n <= 0) return String(v);
  const d = new Date(n);
  if (isNaN(d.getTime())) return String(v);
  const p = x => String(x).padStart(2, "0");
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} `
       + `${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

function renderRecordsTable(rows) {
  const el = document.getElementById("records");
  const flat = rows.slice(-100).reverse().map(x => {
    const rec = (x && x.record !== undefined) ? x.record : x;
    return Object.assign({ ts: x && x.ts ? x.ts : null }, rec || {});
  });
  if (!flat.length) {
    el.innerHTML = '<em class="hint">No records sampled yet for this stream.</em>';
    return;
  }
  const present = new Set();
  flat.forEach(r => Object.keys(r).forEach(k => { if (r[k] !== null && r[k] !== undefined) present.add(k); }));
  let cols = COL_ORDER.filter(c => present.has(c));
  [...present].sort().forEach(c => { if (!cols.includes(c)) cols.push(c); });
  cols = cols.slice(0, MAX_COLS);

  const head = `<thead><tr>${cols.map(c =>
    `<th data-col="${c}">${COL_LABEL[c] || c}<span class="col-resize"></span></th>`).join("")}</tr></thead>`;
  const colgroup = `<colgroup>${cols.map(c =>
    `<col data-col="${c}" style="width:${colWidth(c)}px">`).join("")}</colgroup>`;
  const body = flat.map(r => {
    const full = escapeHtml(JSON.stringify(r));
    return `<tr title="${full}">${cols.map(c =>
      `<td class="col-${c}">${cellHtml(c, r[c])}</td>`).join("")}</tr>`;
  }).join("");
  el.innerHTML = `<table class="rec-table">${colgroup}${head}<tbody>${body}</tbody></table>`;
  document.getElementById("counts").textContent = `${flat.length} record(s)`;
  attachColumnResizers(el);
}

function attachColumnResizers(el) {
  el.querySelectorAll("th .col-resize").forEach(handle => {
    handle.addEventListener("mousedown", ev => {
      ev.preventDefault();
      ev.stopPropagation();
      const th = handle.parentElement;
      const col = th.dataset.col;
      const colEl = el.querySelector(`col[data-col="${col}"]`);
      const startX = ev.pageX;
      const startW = colEl ? colEl.getBoundingClientRect().width : colWidth(col);
      document.body.classList.add("col-resizing");
      const onMove = e => {
        const w = Math.max(48, startW + (e.pageX - startX));
        colWidths[col] = w;
        if (colEl) colEl.style.width = w + "px";
      };
      const onUp = () => {
        document.body.classList.remove("col-resizing");
        document.removeEventListener("mousemove", onMove);
        document.removeEventListener("mouseup", onUp);
      };
      document.addEventListener("mousemove", onMove);
      document.addEventListener("mouseup", onUp);
    });
  });
}

function cellHtml(col, val) {
  if (val === null || val === undefined) return '<span class="na">—</span>';
  if (TIME_COLS.has(col)) return `<span class="mono">${fmtDateTime(val)}</span>`;
  if (col === "durationMs" || col === "p95Ms") return `<span class="mono">${fmt(Math.round(val))} ms</span>`;
  if (col === "ratio") return `<span class="mono">${(val * 100).toFixed(1)}%</span>`;
  if (col === "resultSignature") {
    const n = Number(val);
    const cls = n >= 500 ? "bad" : (n >= 400 ? "warn" : "good");
    return `<span class="badge ${cls}">${escapeHtml(val)}</span>`;
  }
  if (col === "success" || col === "error") {
    const ok = (col === "success") ? !!val : !val;
    return `<span class="badge ${ok ? "good" : "bad"}">${ok ? "yes" : "no"}</span>`;
  }
  if (col === "severity") {
    const cls = String(val).toUpperCase() === "CRITICAL" ? "bad" : "warn";
    return `<span class="badge ${cls}">${escapeHtml(val)}</span>`;
  }
  if (col === "correlationId") return `<span class="mono dim">${escapeHtml(String(val).slice(0, 8))}</span>`;
  if (typeof val === "object") return `<span class="mono dim">${escapeHtml(JSON.stringify(val))}</span>`;
  return escapeHtml(String(val));
}

function escapeHtml(s) {
  return String(s).replace(/[&<>]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;" }[c]));
}

/* ---- insights ---- */
function renderInsights(insights) {
  const all = insights || { events: [], status: [], models: [] };
  syncModelOptions(all.models || []);
  const isAll = selectedModel === "all";
  const status = (all.status || []).filter(s => (s.model || "all") === selectedModel);
  const events = (all.events || []).filter(e => isAll || e.model === selectedModel);
  latest = { events, status };
  fillList("events", events.slice(0, 8), true);
  fillList("status", status, false);
}

function syncModelOptions(models) {
  if (JSON.stringify(models) === JSON.stringify(knownModels)) return;
  knownModels = models;
  const sel = document.getElementById("model-select");
  const cur = sel.value;
  sel.innerHTML = '<option value="all">All models</option>' +
    models.map(m => `<option value="${escapeHtml(m)}">${escapeHtml(m)}</option>`).join("");
  sel.value = models.includes(cur) || cur === "all" ? cur : "all";
  selectedModel = sel.value;
}

function fillList(id, items, isEvent) {
  const ul = document.getElementById(id);
  ul.innerHTML = "";
  (items || []).forEach(i => {
    const li = document.createElement("li");
    li.className = i.sev;
    if (isEvent) {
      li.textContent = i.text;
    } else {
      li.innerHTML = `<span class="comp">${i.component}</span>${escapeHtml(i.text)}`;
    }
    ul.appendChild(li);
  });
  if (!items || !items.length) {
    const li = document.createElement("li");
    li.className = "muted-li";
    li.textContent = isEvent ? "No recent events." : "Waiting for data\u2026";
    ul.appendChild(li);
  }
}

/* ---- SSE ---- */
function connect() {
  const es = new EventSource("/stream");
  es.onopen = () => document.getElementById("conn").style.color = "#2e7d32";
  es.onerror = () => document.getElementById("conn").style.color = "#c62828";
  es.onmessage = ev => {
    const data = JSON.parse(ev.data);
    window._topology = data.topology;
    window._insights = data.insights;
    const job = data.topology.job;
    document.getElementById("job").textContent =
      data.topology.error ? "Flink: " + data.topology.error : (job ? "job " + job.slice(0, 8) : "");
    renderInsights(data.insights);
    render(data.topology);
    // refresh node severity dots without full relayout
    gNodes.selectAll("circle.sevdot")
      .attr("fill", v => { const s = nodeSeverity(v); return s ? SEV_COLOR[s] : "#2b3947"; });
    refreshPanel();
  };
}

function refreshPanel() {
  if (selectedTap) { refreshRecords(); return; }
  if (selectedId) {
    const v = nodeById.get(selectedId);
    if (v) showComponentInfo(v);
  }
}

window.addEventListener("resize", () => { layout = null; initSvg(); });
document.getElementById("model-select").addEventListener("change", e => {
  selectedModel = e.target.value;
  if (window._insights) renderInsights(window._insights);
  gNodes.selectAll("circle.sevdot")
    .attr("fill", v => { const s = nodeSeverity(v); return s ? SEV_COLOR[s] : "#2b3947"; });
  refreshPanel();
});
initSvg();
connect();
setInterval(animateParticles, 1000);
