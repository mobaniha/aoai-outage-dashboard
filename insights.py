"""
Threshold-aware insight engine. Mirrors the Java detector constants so the UI can
surface near-misses and recoveries (not just hard alerts):

  - "p95 elevated 2.4x baseline but under 3x threshold"
  - "p95 spiked 4x baseline, recovered"
  - "7 5xx (6%) - climbing but below 10% threshold"

Fed by StreamTapSink pushes for the 'latency-1min-p95' and 'error-rate-detector'
streams via InsightEngine.observe(stream, message).
"""
import time
import threading
import collections

# --- mirror EventHubConsumer constants ---
BASELINE_FLOOR_MS = 1000.0
WARN_FACTOR = 3.0
CRIT_FACTOR = 5.0
EMA_ALPHA = 0.2

ERROR_WARN_RATIO = 0.10
ERROR_CRIT_RATIO = 0.25
ERROR_MIN_VOL = 20

EVENT_TTL_S = 150          # notable events linger this long
MAX_EVENTS = 60
PERIODIC_EVERY_TICKS = 4   # emit per-component status every N ticks (~4s)
ROLL_WINDOW_S = 60         # rolling window for live per-model stats
SILENCE_WARN_S = 600       # 10 min, matches VOLUME_DROP_WARN_MIN


class InsightEngine:
    """
    Maintains two kinds of insights:

      * events  - notable, time-limited: threshold breaches, near-misses,
                  recoveries, and alerts emitted by the job.
      * status  - one rolling line PER COMPONENT, refreshed every few seconds
                  from the live tapped data, so every box in the graph reports
                  what it is currently doing even when nothing is wrong.
    """

    def __init__(self):
        self.lock = threading.Lock()
        # live per-model rolling samples: model -> deque[(ts, durMs, code)]
        self.win = collections.defaultdict(lambda: collections.deque(maxlen=5000))
        self.last_seen = {}                                    # model -> ts
        self.ingest_ts = collections.deque(maxlen=20000)       # parsed-event timestamps
        self.p95_hist = collections.defaultdict(lambda: collections.deque(maxlen=8))
        self.recent_breach = collections.defaultdict(lambda: collections.deque(maxlen=6))
        self.baseline = {}
        self.prev_breach = {}
        self.events = collections.deque(maxlen=MAX_EVENTS)
        self.status = {}                                       # (component, model) -> dict
        self._active = []                                      # models seen in last cycle
        self._tick = 0

    # ---- ingestion -------------------------------------------------------
    def observe(self, stream, msg):
        rec = (msg or {}).get("record", {}) or {}
        now = time.time()
        with self.lock:
            if stream == "parse-records":
                self.ingest_ts.append(now)
            elif stream == "filter-chatcompletions":
                self._ingest_call(rec, now)
            elif stream == "latency-1min-p95":
                self._on_latency_window(rec)
            elif stream == "error-rate-detector":
                self._on_error_window(rec)
            elif stream == "alert-sink":
                self._on_alert(rec)

    def _ingest_call(self, rec, now):
        model = rec.get("modelDeploymentName", "unknown")
        try:
            dur = float(rec.get("durationMs", 0) or 0)
            code = int(rec.get("resultSignature", 0) or 0)
        except (TypeError, ValueError):
            return
        self.win[model].append((now, dur, code))
        self.last_seen[model] = now

    # ---- precise window-driven events ------------------------------------
    def _on_latency_window(self, r):
        model = r.get("model", "unknown")
        try:
            p95 = float(r.get("p95Ms", 0))
        except (TypeError, ValueError):
            return
        base = max(self.baseline.get(model, BASELINE_FLOOR_MS), BASELINE_FLOOR_MS)
        factor = p95 / base if base else 0.0
        self.p95_hist[model].append(p95)
        breach = p95 >= WARN_FACTOR * base
        self.recent_breach[model].append(breach)

        if breach:
            sev = "critical" if p95 >= CRIT_FACTOR * base else "warn"
            self._push(sev, f"{model}: p95 {p95:.0f}ms = {factor:.1f}x baseline {base:.0f}ms", model)
            self.prev_breach[model] = True
        else:
            if self.prev_breach.get(model):
                self._push("ok", f"{model}: latency recovered - p95 back to {p95:.0f}ms "
                                  f"({factor:.1f}x baseline)", model)
            elif factor >= 2.0:
                self._push("watch", f"{model}: p95 elevated ({factor:.1f}x baseline) but under "
                                    f"{WARN_FACTOR:.0f}x threshold", model)
            self.prev_breach[model] = False
            self.baseline[model] = max(EMA_ALPHA * p95 + (1 - EMA_ALPHA) * base, BASELINE_FLOOR_MS)

    def _on_error_window(self, r):
        model = r.get("model", "unknown")
        try:
            ratio = float(r.get("ratio", 0))
            total = int(r.get("total", 0))
            errs = int(r.get("errors", 0))
        except (TypeError, ValueError):
            return
        if total >= ERROR_MIN_VOL and ratio >= ERROR_WARN_RATIO:
            sev = "critical" if ratio >= ERROR_CRIT_RATIO else "warn"
            self._push(sev, f"{model}: 5xx error rate {ratio * 100:.0f}% ({errs}/{total})", model)
        elif errs > 0 and ratio < ERROR_WARN_RATIO:
            tail = "" if total >= ERROR_MIN_VOL else f" (low volume {total})"
            self._push("watch", f"{model}: {errs} 5xx ({ratio * 100:.0f}%) - climbing but below "
                                f"{ERROR_WARN_RATIO * 100:.0f}% threshold{tail}", model)

    def _on_alert(self, r):
        sev = "critical" if r.get("severity") == "CRITICAL" else "warn"
        msg = r.get("message")
        if msg:
            self._push(sev, f"ALERT: {msg}", r.get("model"))

    # ---- periodic per-component status -----------------------------------
    def tick(self):
        with self.lock:
            self._tick += 1
            if self._tick % PERIODIC_EVERY_TICKS == 0:
                self._emit_periodic()

    def _recent(self, model, window=ROLL_WINDOW_S):
        cutoff = time.time() - window
        return [s for s in self.win[model] if s[0] >= cutoff]

    @staticmethod
    def _p95(durs):
        if not durs:
            return 0.0
        s = sorted(durs)
        return s[min(len(s) - 1, int(0.95 * len(s)))]

    def _emit_periodic(self):
        now = time.time()
        self._active = [m for m, t in self.last_seen.items() if now - t < 120]
        # Rebuild status fresh each cycle, keyed by (component, model-label).
        # Label "all" is the cross-model aggregate; one label per active model.
        new_status = {}
        for label in ["all"] + sorted(self._active):
            for comp, sev, text in self._component_lines(label, now):
                new_status[(comp, label)] = {
                    "component": comp, "model": label, "sev": sev,
                    "text": text, "ts": now,
                }
        self.status = new_status

    def _component_lines(self, label, now):
        """Return [(component, sev, text)] describing each box for one model label."""
        active = self._active
        if label == "all":
            models = active
            samples = [s for m in active for s in self._recent(m)]
            rate = sum(1 for t in self.ingest_ts if t >= now - 10) / 10.0
            mc = len(active)
        else:
            models = [label]
            samples = self._recent(label)
            rate = len(self._recent(label, 10)) / 10.0
            mc = 1
        lines = []

        # Source / ingest throughput.
        lines.append(("EventHub-aoai", "info",
                      f"ingesting ~{rate:.0f} rec/s; {mc} model(s) active" if label == "all"
                      else f"{label}: ~{rate:.1f} rec/s"))

        total = len(samples)
        if total:
            errs = sum(1 for _, _, c in samples if c >= 500)
            ratio = errs / total
            ok = sum(1 for _, _, c in samples if c == 200)
            scope = f"across {mc} model(s)" if label == "all" else f"({label})"
            lines.append(("filter-chatcompletions", "info",
                          f"{total} ChatCompletions in {ROLL_WINDOW_S}s {scope}"))
            lines.append(("filter-200", "info",
                          f"{ok}/{total} succeeded ({ok / total * 100:.0f}% 200 OK)"))
            esev = "warn" if ratio >= ERROR_WARN_RATIO else ("watch" if errs else "ok")
            note = ("over threshold" if ratio >= ERROR_WARN_RATIO
                    else (f"below {ERROR_WARN_RATIO * 100:.0f}% threshold" if errs else "no 5xx"))
            lines.append(("error-rate-detector", esev,
                          f"{errs} 5xx of {total} ({ratio * 100:.0f}%) - {note}"))

            durs = [d for _, d, c in samples if c == 200]
            if durs:
                ref = (label if label != "all"
                       else max(active, key=lambda m: len(self._recent(m)), default="unknown"))
                p95 = self._p95(durs)
                avg = sum(durs) / len(durs)
                base = max(self.baseline.get(ref, BASELINE_FLOOR_MS), BASELINE_FLOOR_MS)
                factor = p95 / base if base else 0
                lsev = "warn" if p95 >= WARN_FACTOR * base else ("watch" if factor >= 2 else "ok")
                lines.append(("latency-1min-p95", "info",
                              f"{ref}: p95 {p95:.0f}ms, avg {avg:.0f}ms ({len(durs)} calls)"))
                lines.append(("latency-detector", lsev,
                              f"{ref}: p95 {factor:.1f}x baseline {base:.0f}ms"))
        else:
            lines.append(("error-rate-detector", "ok", "no recent traffic to evaluate"))

        # Flapping: high->low->high oscillation.
        unstable = [m for m in models if self._is_flapping(m)]
        if unstable:
            lines.append(("flapping-detector", "warn", f"oscillation in {', '.join(unstable)}"))
        else:
            lines.append(("flapping-detector", "ok", "stable - no oscillation"))

        # Volume drop: silence per relevant model.
        relevant = [m for m in models if m in self.last_seen]
        if relevant:
            youngest = min(now - self.last_seen[m] for m in relevant)
            stale = [m for m in relevant if now - self.last_seen[m] >= SILENCE_WARN_S]
            if stale:
                lines.append(("volume-drop-detector", "warn", f"silent: {', '.join(stale[:3])}"))
            else:
                tail = (f"{len(relevant)} model(s) active; " if label == "all" else "")
                lines.append(("volume-drop-detector", "ok",
                              f"{tail}last call {youngest:.0f}s ago"))

        # Alert sink summary (scoped to label).
        def _hit(e):
            return label == "all" or e.get("model") == label
        crit = sum(1 for e in self.events
                   if e["sev"] == "critical" and now - e["ts"] < EVENT_TTL_S and _hit(e))
        warn = sum(1 for e in self.events
                   if e["sev"] == "warn" and now - e["ts"] < EVENT_TTL_S and _hit(e))
        asev = "critical" if crit else ("warn" if warn else "ok")
        lines.append(("alert-sink", asev,
                      f"{crit} critical / {warn} warning alerts in last {EVENT_TTL_S // 60}m"
                      if (crit or warn) else "no active alerts"))
        return lines

    def _is_flapping(self, model):
        h = list(self.recent_breach[model])
        for i in range(len(h) - 2):
            if h[i] and not h[i + 1] and h[i + 2]:
                return True
        return False

    # ---- helpers ---------------------------------------------------------
    def _status(self, component, sev, text):
        self.status[component] = {"component": component, "sev": sev,
                                  "text": text, "ts": time.time()}

    def _push(self, sev, text, model=None):
        self.events.append({"sev": sev, "text": text, "model": model,
                            "ts": time.time()})

    def current(self):
        with self.lock:
            now = time.time()
            events = [dict(e) for e in self.events if now - e["ts"] <= EVENT_TTL_S]
            status = [dict(s) for s in self.status.values()]
            return {"events": events[-30:][::-1], "status": status,
                    "models": sorted(self._active)}

