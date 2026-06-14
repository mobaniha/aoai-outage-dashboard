"""
Schema-driven insight engine.

Unlike the previous AOAI-specific version, this engine makes no assumptions about
stream names. It inspects whatever records the running Flink job pushes via
StreamTapSink (POST /ingest/<stream>) and derives, per stream:

  * status  - one rolling line PER (stream, entity), refreshed every few seconds
              from live tapped data, so every tapped box reports what it is
              currently doing even when nothing is wrong.
  * events  - notable, time-limited transitions: a stream going unhealthy/erroring
              (breach) and later recovering, emitted only on state change so busy
              streams don't flood the feed.

"Entity" is the natural per-row grouping key (service / model / deployment), so
the model dropdown filters by it. Severity is inferred generically from common
health fields (severity, status, healthy/bad, isError, errorCount) and from
p95-vs-baseline elevation when those fields are present.
"""
import time
import threading
import collections

# Fields that identify the logical entity a record belongs to (first match wins).
ENTITY_KEYS = ("service", "model", "modelDeploymentName", "deployment", "name")

# Numeric latency-ish fields we know how to summarize.
LATENCY_KEYS = ("p95Ms", "latencyMs", "meanMs", "durationMs")

# Status strings that indicate trouble.
BAD_STATUS = {"CRIT", "CRITICAL", "DOWN", "UNHEALTHY", "BAD", "ALERT", "ALERTING", "FIRING"}

SEV_RANK = {"ok": 0, "info": 1, "watch": 2, "warn": 3, "critical": 4}

EVENT_TTL_S = 150          # notable events linger this long
MAX_EVENTS = 80
PERIODIC_EVERY_TICKS = 4   # rebuild per-component status every N ticks (~4s)
ROLL_WINDOW_S = 60         # rolling window for live per-stream stats
ACTIVE_TTL_S = 120         # entity/stream considered active if seen within this
P95_ELEVATED_FACTOR = 1.5  # p95 >= 1.5x baseline -> "watch"


def _to_float(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _entity_of(rec):
    for k in ENTITY_KEYS:
        if rec.get(k) not in (None, ""):
            return str(rec[k])
    return "all"


def _percentile(values, q=0.95):
    if not values:
        return 0.0
    s = sorted(values)
    return s[min(len(s) - 1, int(q * len(s)))]


def record_severity(rec):
    """Infer a severity for a single record from common health-signal fields."""
    sev = rec.get("severity")
    if sev is not None:
        u = str(sev).upper()
        if "CRIT" in u:
            return "critical"
        if "WARN" in u:
            return "warn"
        if "INFO" in u:
            return "info"

    status = str(rec.get("status", "")).upper()
    if status in BAD_STATUS:
        return "critical" if ("CRIT" in status or status in ("DOWN", "FIRING")) else "warn"

    if rec.get("bad") is True or rec.get("healthy") is False or rec.get("isError") is True:
        return "warn"

    ec = _to_float(rec.get("errorCount"))
    if ec is not None and ec > 0:
        return "watch"

    p95 = _to_float(rec.get("p95Ms"))
    base = _to_float(rec.get("baselineP95Ms"))
    if p95 is not None and base and base > 0 and p95 >= P95_ELEVATED_FACTOR * base:
        return "watch"

    return "ok"


def _metric_summary(rec):
    """Build a short, human metric string from whatever fields a record has."""
    parts = []
    p95 = _to_float(rec.get("p95Ms"))
    base = _to_float(rec.get("baselineP95Ms"))
    if p95 is not None:
        s = f"p95 {p95:.0f}ms"
        if base and base > 0:
            s += f" ({p95 / base:.1f}x baseline)"
        parts.append(s)
    mean = _to_float(rec.get("meanMs"))
    if mean is not None:
        parts.append(f"avg {mean:.0f}ms")
    lat = _to_float(rec.get("latencyMs"))
    if lat is not None and p95 is None:
        parts.append(f"{lat:.0f}ms")
    ec = _to_float(rec.get("errorCount"))
    if ec is not None:
        parts.append(f"{int(ec)} err")
    cnt = _to_float(rec.get("count"))
    if cnt is not None:
        parts.append(f"n={int(cnt)}")
    if rec.get("status"):
        parts.append(str(rec["status"]))
    return ", ".join(parts)


class InsightEngine:
    def __init__(self):
        self.lock = threading.Lock()
        # stream -> deque[(ts, rec, entity)]
        self.win = collections.defaultdict(lambda: collections.deque(maxlen=4000))
        self.stream_last = {}                 # stream -> ts
        self.entity_last = {}                 # entity -> ts
        self.prev_sev = {}                    # (stream, entity) -> last severity
        self.events = collections.deque(maxlen=MAX_EVENTS)
        self.status = {}                      # (stream, label) -> dict
        self._active_entities = []
        self._tick = 0

    # ---- ingestion -------------------------------------------------------
    def observe(self, stream, msg):
        rec = (msg or {}).get("record", msg) or {}
        if not isinstance(rec, dict):
            rec = {}
        now = time.time()
        entity = _entity_of(rec)
        with self.lock:
            self.win[stream].append((now, rec, entity))
            self.stream_last[stream] = now
            self.entity_last[entity] = now
            self._detect_transition(stream, rec, entity, now)

    def _detect_transition(self, stream, rec, entity, now):
        sev = record_severity(rec)
        key = (stream, entity)
        prev = self.prev_sev.get(key, "ok")
        if SEV_RANK[sev] == SEV_RANK[prev]:
            return  # no state change -> no event (avoids flooding)
        label = entity if entity != "all" else "all"
        metrics = _metric_summary(rec)
        if SEV_RANK[sev] > SEV_RANK[prev] and sev in ("watch", "warn", "critical"):
            tail = f" - {metrics}" if metrics else ""
            self._push(sev, f"{label}: {stream} {sev.upper()}{tail}", entity, stream)
        elif SEV_RANK[sev] < SEV_RANK[prev] and prev in ("warn", "critical"):
            tail = f" - {metrics}" if metrics else ""
            self._push("ok", f"{label}: {stream} recovered{tail}", entity, stream)
        self.prev_sev[key] = sev

    # ---- periodic per-stream status --------------------------------------
    def tick(self):
        with self.lock:
            self._tick += 1
            if self._tick % PERIODIC_EVERY_TICKS == 0:
                self._emit_periodic()

    def _emit_periodic(self):
        now = time.time()
        self._active_entities = [e for e, t in self.entity_last.items()
                                 if e != "all" and now - t < ACTIVE_TTL_S]
        labels = ["all"] + sorted(self._active_entities)
        new_status = {}
        for stream in list(self.win.keys()):
            if now - self.stream_last.get(stream, 0) > ACTIVE_TTL_S:
                continue
            for label in labels:
                line = self._summarize(stream, label, now)
                if line:
                    sev, text = line
                    new_status[(stream, label)] = {
                        "component": stream, "model": label,
                        "sev": sev, "text": text, "ts": now,
                    }
        self.status = new_status

    def _summarize(self, stream, label, now):
        cutoff = now - ROLL_WINDOW_S
        recent = [(t, r, e) for (t, r, e) in self.win[stream]
                  if t >= cutoff and (label == "all" or e == label)]
        if not recent:
            return None
        n = len(recent)
        rate = sum(1 for t, _, _ in recent if t >= now - 10) / 10.0

        # Aggregate severity across the window.
        sev = "ok"
        for _, r, _ in recent:
            rs = record_severity(r)
            if SEV_RANK[rs] > SEV_RANK[sev]:
                sev = rs

        parts = [f"~{rate:.1f}/s", f"{n} rec/{ROLL_WINDOW_S}s"]

        # Latency-style aggregate if any latency field is present.
        for key in LATENCY_KEYS:
            lat_vals = [_to_float(r.get(key)) for _, r, _ in recent
                        if _to_float(r.get(key)) is not None]
            if lat_vals:
                p95 = _percentile(lat_vals, 0.95)
                avg = sum(lat_vals) / len(lat_vals)
                parts.append(f"{key.replace('Ms', '')} p95 {p95:.0f}ms / avg {avg:.0f}ms")
                break

        # Error / health rollups.
        errs = sum(int(_to_float(r.get("errorCount")) or 0) for _, r, _ in recent)
        is_errs = sum(1 for _, r, _ in recent if r.get("isError") is True)
        bad = sum(1 for _, r, _ in recent if r.get("bad") is True or r.get("healthy") is False)
        if errs:
            parts.append(f"{errs} errors")
        if is_errs:
            parts.append(f"{is_errs}/{n} failed")
        if bad:
            parts.append(f"{bad} unhealthy")

        # Status distribution (e.g., NORMAL vs WARN).
        statuses = [str(r.get("status")) for _, r, _ in recent if r.get("status")]
        if statuses:
            common = collections.Counter(statuses).most_common(1)[0]
            if common[1] != n or common[0] not in ("NORMAL", "OK", "HEALTHY"):
                parts.append(f"status {common[0]}")

        return sev, " · ".join(parts)

    # ---- helpers ---------------------------------------------------------
    def _push(self, sev, text, entity=None, component=None):
        self.events.append({"sev": sev, "text": text, "model": entity,
                            "component": component, "ts": time.time()})

    def current(self):
        with self.lock:
            now = time.time()
            events = [dict(e) for e in self.events if now - e["ts"] <= EVENT_TTL_S]
            status = [dict(s) for s in self.status.values()]
            return {"events": events[-40:][::-1], "status": status,
                    "models": sorted(self._active_entities)}
