"""
Flask backend for the Flink Outage Detector live UI.

Two data sources:
  1. Flink REST API (:8081)  -> topology + per-stream in/out counts (polled 1 Hz)
  2. StreamTapSink HTTP push  -> POST /ingest/<stream> with sampled records

Serves the browser via Server-Sent Events (/stream) plus on-demand record
browsing (/records/<stream>).
"""
import time
import json
import threading
import collections

import requests
from flask import Flask, Response, jsonify, request, render_template

from insights import InsightEngine

FLINK = "http://localhost:8081"
POLL_INTERVAL_S = 1.0
RING_SIZE = 200

app = Flask(__name__)

# Per-stream ring buffers of recently sampled records (pushed by the job).
RING = collections.defaultdict(lambda: collections.deque(maxlen=RING_SIZE))

# Latest topology snapshot served to the browser.
TOPO = {"vertices": [], "edges": [], "ts": 0, "error": None, "job": None}
INS = InsightEngine()

# Streams the job taps (RING keys). A vertex maps to one of these (after
# stripping the Flink "Source: " / "Sink: " prefix) to enable record browsing.
# This is only a hint set: the live RING keys (whatever the running job actually
# pushes to /ingest/<stream>) are unioned in at poll time, so the dashboard
# adapts to any job without code changes.
TAPPED = {
    "parse-records", "filter-chatcompletions", "filter-200",
    "latency-1min-p95", "error-rate-detector", "alert-sink",
}

# Plumbing operators hidden from the graph (edges collapsed through them).
HIDE_NAMES = {"watermarks"}

# Keyword -> category rules, scanned in order against the operator name. Drives
# node styling on the frontend and works for any job (not just the AOAI one).
CATEGORY_RULES = [
    ("sink", "sink"),
    ("source", "source"),
    ("file-", "source"),
    ("kafka", "source"),
    ("eventhub", "source"),
    ("filter", "filter"),
    ("normalize", "window"),
    ("window", "window"),
    ("classify", "detector"),
    ("detector", "detector"),
    ("incident", "detector"),
    ("lifecycle", "detector"),
    ("alert", "detector"),
    ("page", "detector"),
    ("warn", "detector"),
]

# Optional human-friendly descriptions per named stream/operator (best-effort;
# unknown operators simply have no description).
DESCRIBE = {
    "EventHub-aoai": "Raw events polled from EventHub",
    "filter-chatcompletions": "Keep operationName = ChatCompletions_Create",
    "filter-200": "Successful (HTTP 200) calls, for latency",
    "latency-1min-p95": "Per-model 1-min p95 latency window",
    "latency-detector": "p95 vs rolling baseline (3x WARN / 5x CRIT)",
    "flapping-detector": "CEP high->recover->high instability",
    "error-rate-detector": "5-min 5xx ratio per model",
    "volume-drop-detector": "Silent-outage timer per model",
    "alert-sink": "Routes alerts to the notification channel",
}


def categorize(base):
    low = base.lower()
    for kw, cat in CATEGORY_RULES:
        if kw in low:
            return cat
    return "other"


def base_name(name):
    for prefix in ("Source: ", "Sink: "):
        if name.startswith(prefix):
            return name[len(prefix):]
    return name


def is_hidden(base):
    return base in HIDE_NAMES or base.startswith("tap-") or base.startswith("Print")


def resolve_tap(name, base, streams):
    """Map a vertex to a tapped stream name from the live set `streams`.

    Matching is tolerant so node names line up with the StreamTapSink labels the
    running job emits:
      1. exact match on the base name or any chained "a -> b -> c" segment;
      2. prefix/containment (e.g. operator "warn-window" -> stream
         "warn-window-5m", or a stream that embeds the operator name).
    Returns None when nothing plausibly matches (the UI then offers the live
    stream list as a fallback).
    """
    segs = [base] + [s.strip() for s in
                     name.replace("Source:", "").replace("Sink:", "").split("->")]
    segs = [s for s in segs if s]
    for s in segs:
        if s in streams:
            return s
    for s in segs:
        for st in streams:
            if st.startswith(s) or s.startswith(st) or s in st or st in s:
                return st
    return None


def collapse_edges(vertices, edges, hidden_ids):
    """Reconnect visible nodes across chains of hidden nodes."""
    succ = collections.defaultdict(list)
    for e in edges:
        succ[e["from"]].append(e["to"])
    visible_ids = {v["id"] for v in vertices if v["id"] not in hidden_ids}

    result = set()
    for vid in visible_ids:
        stack = list(succ[vid])
        seen = set()
        while stack:
            n = stack.pop()
            if n in seen:
                continue
            seen.add(n)
            if n in visible_ids:
                result.add((vid, n))
            elif n in hidden_ids:
                stack.extend(succ[n])
    return [{"from": a, "to": b} for a, b in result]


def running_job():
    jobs = requests.get(f"{FLINK}/jobs", timeout=3).json()["jobs"]
    return next(j["id"] for j in jobs if j["status"] == "RUNNING")


def _records_metric(metrics, *keys):
    for k in keys:
        if k in metrics and metrics[k] not in (None, ""):
            try:
                return int(metrics[k])
            except (TypeError, ValueError):
                pass
    return 0


def poll_loop():
    prev_out = {}
    while True:
        try:
            jid = running_job()
            plan = requests.get(f"{FLINK}/jobs/{jid}", timeout=3).json()

            # Streams the running job is actually pushing records for.
            tapped_streams = set(TAPPED) | set(RING.keys())

            raw_verts, hidden_ids = [], set()
            for v in plan["vertices"]:
                base = base_name(v["name"])
                m = v.get("metrics", {})
                vin = _records_metric(m, "read-records", "numRecordsIn")
                vout = _records_metric(m, "write-records", "numRecordsOut")
                rate = max(0, vout - prev_out.get(v["id"], vout))
                prev_out[v["id"]] = vout
                if is_hidden(base):
                    hidden_ids.add(v["id"])
                raw_verts.append({
                    "id": v["id"],
                    "name": v["name"],
                    "base": base,
                    "display": base,
                    "category": categorize(base),
                    "tap": resolve_tap(v["name"], base, tapped_streams),
                    "status": v.get("status", ""),
                    "in": vin,
                    "out": vout,
                    "rate": rate,
                    "desc": DESCRIBE.get(base, ""),
                })

            # Edge list from the job plan's node inputs.
            edges = []
            try:
                jp = requests.get(f"{FLINK}/jobs/{jid}/plan", timeout=3).json()["plan"]
                for n in jp["nodes"]:
                    for i in n.get("inputs", []):
                        edges.append({"from": i["id"], "to": n["id"]})
            except Exception:
                pass

            visible = [v for v in raw_verts if v["id"] not in hidden_ids]
            collapsed = collapse_edges(raw_verts, edges, hidden_ids)

            TOPO.update(vertices=visible, edges=collapsed, ts=time.time(),
                        error=None, job=jid)
        except Exception as e:
            TOPO["error"] = str(e)

        INS.tick()
        time.sleep(POLL_INTERVAL_S)


@app.route("/ingest/<stream>", methods=["POST"])
def ingest(stream):
    rec = request.get_json(force=True, silent=True) or {}
    RING[stream].append(rec)
    INS.observe(stream, rec)
    return ("", 204)


@app.route("/api/topology")
def topology():
    return jsonify(TOPO)


@app.route("/debug/streams")
def debug_streams():
    """List which RING keys currently hold sampled records and how many.

    Use this to confirm what stream names the running job is actually pushing
    to /ingest/<stream>, and which of them match the TAPPED set the UI expects.
    """
    counts = {k: len(v) for k, v in RING.items()}
    return jsonify({
        "ingested_streams": counts,
        "tapped_expected": sorted(TAPPED),
        "matching": sorted(set(counts) & TAPPED),
        "unmatched_ingested": sorted(set(counts) - TAPPED),
    })


@app.route("/records/<stream>")
def records(stream):
    model = request.args.get("model")
    rows = list(RING.get(stream, ()))          # .get avoids creating phantom keys
    if model and model != "all":
        def _m(x):
            rec = x.get("record", x) if isinstance(x, dict) else {}
            keys = ("service", "model", "modelDeploymentName", "deployment")
            vals = [rec.get(k) for k in keys if rec.get(k) not in (None, "")]
            # Keep stream-level/system records visible even when a model filter
            # is selected, because many incident streams do not carry model keys.
            if not vals:
                return True
            return model in vals
        rows = [x for x in rows if _m(x)]
    return jsonify(rows[-100:])


@app.route("/stream")
def sse():
    def gen():
        while True:
            payload = {"topology": TOPO, "insights": INS.current()}
            yield f"data: {json.dumps(payload)}\n\n"
            time.sleep(POLL_INTERVAL_S)
    return Response(gen(), mimetype="text/event-stream")


@app.route("/")
def index():
    return render_template("index.html")


threading.Thread(target=poll_loop, daemon=True).start()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, threaded=True)
