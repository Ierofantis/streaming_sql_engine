(() => {
  "use strict";

  const $ = (id) => document.getElementById(id);
  const num = new Intl.NumberFormat("en-US");
  const compact = new Intl.NumberFormat("en-US", { notation: "compact", maximumFractionDigits: 1 });
  const MB = 1048576;
  const MAX_ROWS_SHOWN = 300;
  const MAX_POINTS = 800;
  const COLORS = { a: "#c98f2e", b: "#4f97d8", out: "#3fae7b", mem: "#9a80e6" };
  const MODE_LABELS = {
    matches: "Rows in both files",
    only_a: "Rows only in A",
    only_b: "Rows only in B",
    differ: "Values that differ",
  };

  const state = {
    files: { a: null, b: null },
    token: { a: 0, b: 0 },
    keyTouched: false,
    pairsTouched: false,
    pairs: [],
    suggestedPairs: [],
    mode: "matches",
    tab: "a",
    running: false,
    job: null,
    stream: null,
    start: null,
    lastTick: null,
    samples: [],
    result: { columns: [], rows: [], total: 0 },
    runs: [],
  };

  // ------------------------------------------------------------ helpers

  async function api(path, body) {
    let response;
    try {
      response = await fetch(path, body === undefined ? undefined : {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
    } catch (err) {
      throw new Error("Cannot reach the app server. Check that it is still running in your terminal.");
    }
    const data = await response.json().catch(() => ({}));
    if (!response.ok) {
      const detail = typeof data.detail === "string" ? data.detail : `The request failed (${response.status}).`;
      throw new Error(detail);
    }
    return data;
  }

  function el(tag, className, text) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text !== undefined) node.textContent = text;
    return node;
  }

  function badge(side) {
    return el("span", `side-badge side-${side.toLowerCase()}`, side.toUpperCase());
  }

  function fileSize(bytes) {
    if (bytes >= 1024 * MB) return `${(bytes / (1024 * MB)).toFixed(2)} GB`;
    if (bytes >= MB) return `${(bytes / MB).toFixed(1)} MB`;
    return `${Math.max(1, Math.round(bytes / 1024))} KB`;
  }

  function duration(seconds) {
    if (seconds < 60) return { value: seconds.toFixed(1), unit: "s" };
    const m = Math.floor(seconds / 60);
    const s = Math.floor(seconds % 60);
    return { value: `${m}:${String(s).padStart(2, "0")}`, unit: "min" };
  }

  function durationText(seconds) {
    const d = duration(seconds);
    return `${d.value} ${d.unit}`;
  }

  function pct(part, whole) {
    if (!whole) return 0;
    return Math.max(0, Math.min(100, (part / whole) * 100));
  }

  // -------------------------------------------------------------- charts

  class LineChart {
    constructor(container, options) {
      this.box = container;
      this.opt = options;
      this.points = [];
      this.markers = [];
      this.hline = null;
      this.hover = null;
      this.canvas = document.createElement("canvas");
      this.empty = el("p", "chart-empty", "No data yet. Run a comparison.");
      container.append(this.canvas, this.empty);
      this.ctx = this.canvas.getContext("2d");
      new ResizeObserver(() => this.draw()).observe(container);
      this.canvas.addEventListener("pointermove", (e) => this.onMove(e));
      this.canvas.addEventListener("pointerleave", () => { this.hover = null; hideTooltip(); this.draw(); });
    }

    reset() {
      this.points = [];
      this.markers = [];
      this.hline = null;
      this.hover = null;
      this.draw();
    }

    push(point) {
      this.points.push(point);
      if (this.points.length > MAX_POINTS) {
        this.points = this.points.filter((_, i) => i % 2 === 0 || i === this.points.length - 1);
      }
    }

    geometry() {
      const w = this.box.clientWidth;
      const h = this.box.clientHeight;
      const m = { l: 52, r: 12, t: 16, b: 24 };
      const last = this.points[this.points.length - 1];
      const xMax = Math.max(last ? last.t : 0, 2);
      let top = this.hline ? this.hline.v : 0;
      for (const p of this.points) if (p.v > top) top = p.v;
      const yStep = niceCeil(((top || 1) * 1.1) / 4);
      const yMax = yStep * Math.max(2, Math.ceil(((top || 1) * 1.1) / yStep));
      return {
        w, h, m, xMax, yMax, yStep,
        x: (t) => m.l + (t / xMax) * (w - m.l - m.r),
        y: (v) => h - m.b - (v / yMax) * (h - m.t - m.b),
      };
    }

    draw() {
      const g = this.geometry();
      const dpr = window.devicePixelRatio || 1;
      if (!g.w || !g.h) return;
      this.canvas.width = Math.round(g.w * dpr);
      this.canvas.height = Math.round(g.h * dpr);
      const c = this.ctx;
      c.setTransform(dpr, 0, 0, dpr, 0, 0);
      c.clearRect(0, 0, g.w, g.h);
      this.empty.hidden = this.points.length > 0;
      if (!this.points.length) return;

      const css = getComputedStyle(document.documentElement);
      const line = css.getPropertyValue("--line").trim();
      const faint = css.getPropertyValue("--faint").trim();
      const muted = css.getPropertyValue("--muted").trim();
      const text = css.getPropertyValue("--text").trim();
      const panel = css.getPropertyValue("--panel").trim();
      c.font = `11px ${css.getPropertyValue("--ui")}`;
      c.lineWidth = 1;

      // Horizontal grid and y labels
      c.textAlign = "right";
      c.textBaseline = "middle";
      for (let v = 0; v <= g.yMax + 1e-9; v += g.yStep) {
        const y = Math.round(g.y(v)) + 0.5;
        c.strokeStyle = line;
        c.beginPath();
        c.moveTo(g.m.l, y);
        c.lineTo(g.w - g.m.r, y);
        c.stroke();
        c.fillStyle = faint;
        c.fillText(this.opt.tick(v), g.m.l - 8, y);
      }

      // X labels
      c.textAlign = "center";
      c.textBaseline = "top";
      const step = niceCeil(g.xMax / 6);
      for (let t = 0; t <= g.xMax + 1e-9; t += step) {
        c.fillStyle = faint;
        c.fillText(`${Math.round(t * 10) / 10}s`, g.x(t), g.h - g.m.b + 7);
      }

      // Reference line (for example the memory baseline)
      if (this.hline) {
        const y = Math.round(g.y(this.hline.v)) + 0.5;
        c.setLineDash([4, 4]);
        c.strokeStyle = faint;
        c.beginPath();
        c.moveTo(g.m.l, y);
        c.lineTo(g.w - g.m.r, y);
        c.stroke();
        c.setLineDash([]);
        c.fillStyle = muted;
        c.textAlign = "right";
        c.textBaseline = "bottom";
        c.fillText(this.hline.label, g.w - g.m.r - 2, y - 3);
      }

      // Phase markers
      for (const marker of this.markers) {
        const x = Math.round(g.x(marker.t)) + 0.5;
        c.setLineDash([3, 3]);
        c.strokeStyle = muted;
        c.beginPath();
        c.moveTo(x, g.m.t);
        c.lineTo(x, g.h - g.m.b);
        c.stroke();
        c.setLineDash([]);
        c.fillStyle = muted;
        c.textBaseline = "top";
        const nearRight = x > g.w - 90;
        c.textAlign = nearRight ? "right" : "left";
        c.fillText(marker.label, x + (nearRight ? -5 : 5), 2);
      }

      // Series: one run of the line per colour; a run never borrows another series' point
      const base = g.y(0);
      let i = 0;
      while (i < this.points.length) {
        const color = this.points[i].c;
        let j = i;
        while (j + 1 < this.points.length && this.points[j + 1].c === color) j++;
        const from = i;
        if (j === i) {
          c.beginPath();
          c.arc(g.x(this.points[i].t), g.y(this.points[i].v), 2, 0, Math.PI * 2);
          c.fillStyle = COLORS[color];
          c.fill();
          i = j + 1;
          continue;
        }
        c.beginPath();
        for (let k = from; k <= j; k++) {
          const p = this.points[k];
          if (k === from) c.moveTo(g.x(p.t), g.y(p.v));
          else c.lineTo(g.x(p.t), g.y(p.v));
        }
        c.strokeStyle = COLORS[color];
        c.lineWidth = 2;
        c.lineJoin = "round";
        c.lineCap = "round";
        c.stroke();
        c.lineTo(g.x(this.points[j].t), base);
        c.lineTo(g.x(this.points[from].t), base);
        c.closePath();
        c.globalAlpha = 0.1;
        c.fillStyle = COLORS[color];
        c.fill();
        c.globalAlpha = 1;
        i = j + 1;
      }

      // Hover crosshair
      if (this.hover !== null && this.points[this.hover]) {
        const p = this.points[this.hover];
        const x = Math.round(g.x(p.t)) + 0.5;
        c.strokeStyle = text;
        c.globalAlpha = 0.5;
        c.lineWidth = 1;
        c.beginPath();
        c.moveTo(x, g.m.t);
        c.lineTo(x, g.h - g.m.b);
        c.stroke();
        c.globalAlpha = 1;
        c.beginPath();
        c.arc(g.x(p.t), g.y(p.v), 6, 0, Math.PI * 2);
        c.fillStyle = panel;
        c.fill();
        c.beginPath();
        c.arc(g.x(p.t), g.y(p.v), 4, 0, Math.PI * 2);
        c.fillStyle = COLORS[p.c];
        c.fill();
      }

      const lastPoint = this.points[this.points.length - 1];
      this.box.setAttribute("aria-label",
        `${this.opt.name} over time. Latest value ${this.opt.value(lastPoint.v)} at ${lastPoint.t.toFixed(1)} seconds.`);
    }

    onMove(event) {
      if (!this.points.length) return;
      const g = this.geometry();
      const rect = this.canvas.getBoundingClientRect();
      const t = ((event.clientX - rect.left - g.m.l) / (g.w - g.m.l - g.m.r)) * g.xMax;
      let best = 0;
      let gap = Infinity;
      this.points.forEach((p, i) => {
        const d = Math.abs(p.t - t);
        if (d < gap) { gap = d; best = i; }
      });
      this.hover = best;
      this.draw();
      const p = this.points[best];
      showTooltip(event, COLORS[p.c], this.opt.value(p.v), `${this.opt.label(p)} at ${p.t.toFixed(1)} s`);
    }
  }

  function niceCeil(value) {
    if (value <= 0) return 1;
    const power = Math.pow(10, Math.floor(Math.log10(value)));
    const f = value / power;
    const nice = f <= 1 ? 1 : f <= 2 ? 2 : f <= 5 ? 5 : 10;
    return nice * power;
  }

  const tooltip = $("tooltip");

  function showTooltip(event, color, value, label) {
    tooltip.replaceChildren();
    const key = el("span", "tip-key");
    key.style.background = color;
    tooltip.append(key, el("strong", "", value), document.createTextNode(" "), el("span", "", label));
    tooltip.hidden = false;
    const box = tooltip.getBoundingClientRect();
    const left = Math.min(event.clientX + 14, window.innerWidth - box.width - 8);
    const top = Math.max(event.clientY - box.height - 12, 8);
    tooltip.style.left = `${Math.max(8, left)}px`;
    tooltip.style.top = `${top}px`;
  }

  function hideTooltip() { tooltip.hidden = true; }

  const rateChart = new LineChart($("chartRate"), {
    name: "Rows read per second",
    tick: (v) => compact.format(v),
    value: (v) => `${num.format(Math.round(v))} rows/s`,
    label: (p) => `reading ${p.c.toUpperCase()}`,
  });
  const memChart = new LineChart($("chartMem"), {
    name: "Memory in megabytes",
    tick: (v) => num.format(Math.round(v)),
    value: (v) => `${num.format(Math.round(v))} MB`,
    label: () => "private memory",
  });

  // --------------------------------------------------------------- files

  function setMeta(side, text, kind) {
    const meta = $(side === "a" ? "metaA" : "metaB");
    meta.textContent = text;
    if (kind) meta.dataset.state = kind; else delete meta.dataset.state;
    $(side === "a" ? "pathA" : "pathB").setAttribute("aria-invalid", kind === "error" ? "true" : "false");
  }

  async function inspect(side) {
    const input = $(side === "a" ? "pathA" : "pathB");
    const path = input.value.trim();
    const token = ++state.token[side];
    if (!path) {
      state.files[side] = null;
      setMeta(side, "CSV, TSV, JSONL or Excel");
      filesChanged();
      return;
    }
    if (state.files[side] && state.files[side].path === path) return;
    setMeta(side, "Reading the file…");
    try {
      const info = await api("/api/inspect", { path });
      if (token !== state.token[side]) return;
      state.files[side] = info;
      input.value = info.path;
      const rows = info.rows_exact ? `${num.format(info.rows)} rows` : `about ${num.format(info.rows)} rows`;
      const kind = info.format === "excel" ? "Excel, converted to CSV" : info.format.toUpperCase();
      setMeta(side, `${info.name} · ${kind} · ${fileSize(info.size)} · ${info.columns.length} columns · ${rows}`, "ok");
      localStorage.setItem(`fc.path.${side}`, info.path);
    } catch (err) {
      if (token !== state.token[side]) return;
      state.files[side] = null;
      setMeta(side, err.message, "error");
    }
    filesChanged();
  }

  function fillSelect(select, columns, keep) {
    const previous = keep !== undefined ? keep : select.value;
    select.replaceChildren();
    for (const column of columns) {
      const option = el("option", "", column);
      option.value = column;
      select.append(option);
    }
    select.disabled = columns.length === 0;
    if (columns.includes(previous)) select.value = previous;
  }

  async function filesChanged() {
    const { a, b } = state.files;
    fillSelect($("keyA"), a ? a.columns : []);
    fillSelect($("keyB"), b ? b.columns : []);
    $("keyHint").textContent = a && b
      ? "Rows match when these two columns hold the same value, compared as text."
      : "Pick both files to choose the key columns.";

    if (a && b) {
      try {
        const suggestion = await api("/api/suggest", { a: a.path, b: b.path });
        state.suggestedPairs = suggestion.pairs || [];
        if (suggestion.key && !state.keyTouched) {
          $("keyA").value = suggestion.key.a;
          $("keyB").value = suggestion.key.b;
          $("keyHint").textContent =
            "Suggested from the column names and sample values. Change it if it is wrong.";
        }
        if (!state.pairsTouched) state.pairs = defaultPairs();
      } catch (err) {
        state.suggestedPairs = [];
      }
    }
    state.pairs = state.pairs.filter((p) => a && b && a.columns.includes(p.a) && b.columns.includes(p.b));
    renderPairs();
    renderTable();
    refresh();
  }

  function defaultPairs() {
    const numeric = state.suggestedPairs.filter((p) => /price|cost|amount|qty|quantity|stock/i.test(`${p.a} ${p.b}`));
    return (numeric.length ? numeric : state.suggestedPairs).slice(0, 1).map((p) => ({ a: p.a, b: p.b }));
  }

  // --------------------------------------------------------------- pairs

  function renderPairs() {
    const host = $("pairs");
    host.replaceChildren();
    const { a, b } = state.files;
    if (!a || !b) return;
    state.pairs.forEach((pair, index) => {
      const row = el("div", "pair");
      const selectA = el("select", "select grow");
      const selectB = el("select", "select grow");
      selectA.setAttribute("aria-label", `Column of file A in pair ${index + 1}`);
      selectB.setAttribute("aria-label", `Column of file B in pair ${index + 1}`);
      fillSelect(selectA, a.columns, pair.a);
      fillSelect(selectB, b.columns, pair.b);
      selectA.addEventListener("change", () => { pair.a = selectA.value; state.pairsTouched = true; refresh(); });
      selectB.addEventListener("change", () => { pair.b = selectB.value; state.pairsTouched = true; refresh(); });
      const remove = el("button", "btn btn-quiet btn-icon");
      remove.type = "button";
      remove.setAttribute("aria-label", `Remove pair ${index + 1}`);
      remove.innerHTML = '<svg class="icon" aria-hidden="true"><use href="#i-x"/></svg>';
      remove.addEventListener("click", () => {
        state.pairs.splice(index, 1);
        state.pairsTouched = true;
        renderPairs();
        refresh();
      });
      row.append(badge("a"), selectA, badge("b"), selectB, remove);
      host.append(row);
    });
  }

  function addPair() {
    const { a, b } = state.files;
    if (!a || !b) return;
    const used = new Set(state.pairs.map((p) => p.a));
    const suggestion = state.suggestedPairs.find((p) => !used.has(p.a));
    const pair = suggestion
      ? { a: suggestion.a, b: suggestion.b }
      : { a: a.columns.find((c) => c !== $("keyA").value) || a.columns[0],
          b: b.columns.find((c) => c !== $("keyB").value) || b.columns[0] };
    state.pairs.push(pair);
    state.pairsTouched = true;
    renderPairs();
    refresh();
  }

  // ----------------------------------------------------------- readiness

  function spec() {
    return {
      a: { path: state.files.a.path, key: $("keyA").value },
      b: { path: state.files.b.path, key: $("keyB").value },
      mode: state.mode,
      strategy: $("strategy").value,
      pairs: state.mode === "differ" ? state.pairs : [],
    };
  }

  function problem() {
    const { a, b } = state.files;
    if (!a && !b) return "Choose two files to compare";
    if (!a) return "Choose file A";
    if (!b) return "Choose file B";
    if (!$("keyA").value || !$("keyB").value) return "Choose the key columns";
    if (state.mode === "differ" && !state.pairs.length) return "Add a pair of columns to compare";
    return "";
  }

  let sqlTimer = 0;

  function refresh() {
    $("pairsGroup").hidden = state.mode !== "differ";
    const issue = problem();
    if (!state.running) {
      $("runBtn").disabled = Boolean(issue);
      if (!state.job) setStatus(issue || "Ready. Press Run or Ctrl+Enter.", "idle");
    }
    clearTimeout(sqlTimer);
    sqlTimer = setTimeout(refreshSql, 120);
  }

  async function refreshSql() {
    const box = $("sql");
    if (problem()) {
      box.textContent = "Pick both files to see the query.";
      box.dataset.ready = "false";
      return;
    }
    try {
      const query = await api("/api/sql", spec());
      box.textContent = query.sql;
      box.dataset.ready = "true";
    } catch (err) {
      box.textContent = err.message;
      box.dataset.ready = "false";
    }
  }

  function setStatus(text, kind) {
    const status = $("runStatus");
    status.textContent = text;
    status.dataset.state = kind;
  }

  function showBanner(text) {
    $("bannerText").textContent = text;
    $("banner").hidden = false;
  }

  // ----------------------------------------------------------------- run

  function setRunning(running) {
    state.running = running;
    const button = $("runBtn");
    button.dataset.running = String(running);
    $("runLabel").textContent = running ? "Stop" : "Run";
    $("runIcon").setAttribute("href", running ? "#i-stop" : "#i-play");
    button.disabled = running ? false : Boolean(problem());
    for (const id of ["strategy", "demoBtn"]) $(id).disabled = running;
  }

  function resetMonitor() {
    state.start = null;
    state.lastTick = null;
    state.samples = [{ t: 0, total: 0 }];
    state.result = { columns: [], rows: [], total: 0 };
    rateChart.reset();
    memChart.reset();
    $("statOut").textContent = "0";
    $("statOutSub").textContent = "Starting…";
    $("statRate").textContent = "0";
    $("statRateSub").textContent = "Rows read per second";
    $("statMem").textContent = "–";
    $("statMemSub").textContent = "Private memory of the run's process";
    $("statTime").textContent = "0.0";
    $("statTimeUnit").textContent = "s";
    $("statTimeSub").textContent = "Starting…";
    $("downloadBtn").hidden = true;
    for (const id of ["laneBuild", "laneProbe", "laneOut"]) setLane(id, 0, "–", false);
  }

  async function run() {
    if (state.running) {
      if (state.job) api(`/api/jobs/${state.job}/cancel`, {}).catch((err) => showBanner(err.message));
      return;
    }
    if (problem()) return;
    $("banner").hidden = true;
    resetMonitor();
    try {
      const job = await api("/api/jobs", spec());
      attach(job.id);
    } catch (err) {
      showBanner(err.message);
      setStatus("The run did not start", "error");
    }
  }

  function attach(id) {
    state.job = id;
    setRunning(true);
    setStatus("Starting…", "running");
    selectTab("result");
    const stream = new EventSource(`/api/jobs/${id}/events`);
    state.stream = stream;
    stream.onmessage = (message) => handle(JSON.parse(message.data));
    stream.onerror = () => {
      if (!state.running) return;
      stream.close();
      setRunning(false);
      setStatus("Connection lost", "error");
      showBanner("Lost the connection to the app server. Check that it is still running in your terminal, then run again.");
    };
  }

  function handle(event) {
    if (event.type === "start") onStart(event);
    else if (event.type === "tick") onTick(event);
    else if (event.type === "done") finish("done", event.run);
    else if (event.type === "cancelled") finish("cancelled", event.run);
    else if (event.type === "error") { showBanner(event.message); finish("error"); }
  }

  function onStart(event) {
    state.start = event;
    state.result = { columns: event.columns, rows: [], total: 0 };
    const sql = $("sql");
    sql.textContent = event.sql;
    sql.dataset.ready = "true";
    $("flowNote").textContent = event.strategy_label;
    memChart.hline = { v: event.baseline / MB, label: `baseline ${Math.round(event.baseline / MB)} MB` };

    const build = event.build;
    const probe = event.probe;
    const verb = { index: "Index", memory: "Load", merge: "Stream" }[event.strategy];
    setLaneHead("laneBuild", build, `${verb} file ${build}`);
    setLaneHead("laneProbe", probe, `Stream file ${probe}`);
    $("laneOut").querySelector(".lane-title").textContent = MODE_LABELS[event.mode];
    renderTable();
  }

  function setLaneHead(id, side, title) {
    const lane = $(id);
    const mark = lane.querySelector(".side-badge");
    mark.className = `side-badge side-${side.toLowerCase()}`;
    mark.textContent = side;
    lane.querySelector(".lane-title").textContent = title;
    lane.querySelector(".fill").className = `fill fill-${side.toLowerCase()}`;
    lane.querySelector(".track").setAttribute("aria-label", title);
  }

  function setLane(id, percent, text, active) {
    const lane = $(id);
    lane.querySelector(".fill").style.width = `${percent}%`;
    lane.querySelector(".track").setAttribute("aria-valuenow", String(Math.round(percent)));
    lane.querySelector(".lane-value").textContent = text;
    lane.dataset.active = String(active);
  }

  function onTick(tick) {
    const start = state.start;
    if (!start) return;
    const previous = state.lastTick;
    state.lastTick = tick;
    const indexing = tick.phase === "indexing";
    const done = tick.phase === "done";

    // Throughput over the last second, counting the file this phase reads
    const merge = start.strategy === "merge";
    const total = merge ? tick.probe_rows + tick.build_rows : indexing ? tick.build_rows : tick.probe_rows;
    if (previous && previous.phase === "indexing" && !indexing && !merge) {
      state.samples = [{ t: previous.elapsed, total: 0 }];
    }
    state.samples.push({ t: tick.elapsed, total });
    if (state.samples.length > 60) state.samples.shift();
    let ref = state.samples[0];
    for (const sample of state.samples) if (sample.t <= tick.elapsed - 1) ref = sample;
    const span = tick.elapsed - ref.t;
    const rate = span > 0 ? (total - ref.total) / span : 0;

    if (!done) {
      const reading = (indexing ? start.build : start.probe).toLowerCase();
      rateChart.push({ t: tick.elapsed, v: rate, c: reading });
      memChart.push({ t: tick.elapsed, v: tick.rss / MB, c: "mem" });
      if (previous && previous.phase === "indexing" && !indexing && start.strategy !== "merge") {
        const marker = { t: tick.elapsed, label: "join starts" };
        rateChart.markers.push(marker);
        memChart.markers.push(marker);
      }
      rateChart.draw();
      memChart.draw();
    }

    // Stat panels
    $("statOut").textContent = num.format(tick.out);
    $("statOutSub").textContent = outCaption(start.mode, tick);
    if (!done) $("statRate").textContent = num.format(Math.round(rate));
    $("statMem").textContent = num.format(Math.round(tick.rss / MB));
    $("statMemSub").textContent =
      `Peak ${num.format(Math.round(tick.peak / MB))} MB · baseline ${Math.round(start.baseline / MB)} MB`;
    const time = duration(tick.elapsed);
    $("statTime").textContent = time.value;
    $("statTimeUnit").textContent = time.unit;

    // Join flow
    const buildPct = indexing ? pct(tick.build_bytes, tick.build_total)
      : start.strategy === "merge" ? pct(tick.build_bytes, tick.build_total) : 100;
    const probePct = done ? 100 : pct(tick.probe_bytes, tick.probe_total);
    const buildWord = { index: "rows indexed", memory: "rows in memory", merge: "rows read" }[start.strategy];
    setLane("laneBuild", buildPct, `${num.format(tick.build_rows)} ${buildWord}`, indexing || start.strategy === "merge");
    setLane("laneProbe", probePct, `${num.format(tick.probe_rows)} rows read`, !indexing && !done);
    const share = start.mode === "differ" ? pct(tick.out, tick.joined) : pct(tick.out, tick.probe_rows);
    const basis = start.mode === "differ" ? "matched rows" : `file ${start.probe}`;
    // The bar grows under the streamed file and stops at the final share.
    setLane("laneOut", share * probePct / 100, `${num.format(tick.out)} rows · ${share.toFixed(1)}% of ${basis}`, !indexing);

    // Status line
    if (!done) {
      const phasePct = indexing ? buildPct : probePct;
      const phaseText = indexing
        ? `${start.strategy === "memory" ? "Loading" : "Indexing"} file ${start.build}`
        : `Joining, streaming file ${start.probe}`;
      setStatus(`${phaseText} · ${phasePct.toFixed(0)}%`, "running");
      $("statTimeSub").textContent = `${phaseText} · ${phasePct.toFixed(0)}%`;
    }

    if (tick.rows && tick.rows.length) appendRows(tick.rows);
    state.result.total = tick.out;
    updateTableNote();
  }

  function outCaption(mode, tick) {
    if (mode === "matches") return "Rows found in both files";
    if (mode === "only_a") return "Rows of A with no match in B";
    if (mode === "only_b") return "Rows of B with no match in A";
    return `Of ${num.format(tick.joined)} matched rows`;
  }

  function finish(outcome, summary) {
    if (state.stream) state.stream.close();
    state.stream = null;
    setRunning(false);
    const tick = state.lastTick;
    const start = state.start;

    if (tick && start) {
      // One source for the figures: the server's summary when there is one.
      const average = summary ? summary.rows_per_sec
        : tick.elapsed > 0 ? (tick.probe_rows + tick.build_rows) / tick.elapsed : 0;
      if (summary) {
        tick.elapsed = summary.elapsed;
        tick.peak = summary.peak;
        const time = duration(summary.elapsed);
        $("statTime").textContent = time.value;
        $("statTimeUnit").textContent = time.unit;
      }
      $("statRate").textContent = num.format(Math.round(average));
      $("statRateSub").textContent = "Average over the run";
      $("statMem").textContent = num.format(Math.round(tick.peak / MB));
      $("statMemSub").textContent = `Peak of the run · baseline ${Math.round(start.baseline / MB)} MB`;
    }

    if (outcome === "done") {
      setStatus(`Done in ${durationText(tick.elapsed)} · ${num.format(tick.out)} rows out`, "done");
      $("statTimeSub").textContent = "Finished";
      const hasRows = tick.out > 0;
      $("downloadBtn").hidden = !hasRows;
      $("downloadBtn").href = `/api/jobs/${state.job}/download`;
    } else if (outcome === "cancelled") {
      setStatus("Stopped before the end", "idle");
      $("statTimeSub").textContent = "Stopped";
    } else {
      setStatus("The run failed", "error");
      $("statTimeSub").textContent = "Failed";
    }
    for (const id of ["laneBuild", "laneProbe", "laneOut"]) $(id).dataset.active = "false";

    if (summary) {
      state.runs.unshift(summary);
      renderRuns();
    }
    renderTable();
  }

  // -------------------------------------------------------------- tables

  function selectTab(tab) {
    state.tab = tab;
    for (const button of document.querySelectorAll(".tab")) {
      button.setAttribute("aria-selected", String(button.dataset.tab === tab));
    }
    renderTable();
  }

  function headerCell(side, name) {
    const th = el("th");
    th.scope = "col";
    if (side) th.append(badge(side));
    th.append(document.createTextNode(name));
    th.title = side ? `${side}.${name}` : name;
    return th;
  }

  function bodyRow(values, differing) {
    const tr = el("tr");
    values.forEach((value, index) => {
      const td = el("td");
      if (value === null || value === undefined || value === "") {
        td.className = "null";
        td.textContent = "empty";
      } else {
        td.textContent = String(value);
        td.title = String(value);
      }
      if (differing && differing.includes(index)) td.classList.add("differs");
      tr.append(td);
    });
    return tr;
  }

  function renderTable() {
    const table = $("grid");
    const head = table.tHead;
    const body = table.tBodies[0];
    const empty = $("tableEmpty");
    head.replaceChildren();
    body.replaceChildren();
    const headRow = el("tr");

    if (state.tab === "result") {
      const { columns, rows } = state.result;
      for (const column of columns) headRow.append(headerCell(column.side, column.name));
      head.append(headRow);
      const fragment = document.createDocumentFragment();
      for (const row of rows) fragment.append(bodyRow(row.v, row.d));
      body.append(fragment);
      empty.hidden = rows.length > 0;
      empty.textContent = !state.start
        ? "No result yet. Choose two files and press Run."
        : state.running ? "Waiting for the first rows…"
        : "No rows. Nothing in these files answers this question.";
    } else {
      const file = state.files[state.tab];
      if (file) {
        for (const column of file.columns) headRow.append(headerCell("", column));
        head.append(headRow);
        const fragment = document.createDocumentFragment();
        for (const row of file.sample) fragment.append(bodyRow(row));
        body.append(fragment);
      }
      empty.hidden = Boolean(file);
      empty.textContent = `Pick file ${state.tab.toUpperCase()} to preview its first rows.`;
    }
    updateTableNote();
  }

  function appendRows(rows) {
    const result = state.result;
    result.rows.push(...rows);
    const overflow = result.rows.length - MAX_ROWS_SHOWN;
    if (overflow > 0) result.rows.splice(0, overflow);
    if (state.tab !== "result") return;

    const wrap = $("tablePanel");
    const pinned = wrap.scrollHeight - wrap.scrollTop - wrap.clientHeight < 32;
    const body = $("grid").tBodies[0];
    const fragment = document.createDocumentFragment();
    for (const row of rows) fragment.append(bodyRow(row.v, row.d));
    body.append(fragment);
    while (body.rows.length > MAX_ROWS_SHOWN) body.deleteRow(0);
    $("tableEmpty").hidden = true;
    if (pinned) wrap.scrollTop = wrap.scrollHeight;
  }

  function updateTableNote() {
    const note = $("tableNote");
    if (state.tab === "result") {
      const { rows, total } = state.result;
      if (!state.start) note.textContent = "";
      else if (total > rows.length) {
        note.textContent = state.running
          ? `A live sample of ${num.format(total)} rows so far`
          : `A sample of ${num.format(rows.length)} out of ${num.format(total)} rows. Download the CSV for all of them.`;
      } else note.textContent = `${num.format(total)} rows`;
    } else {
      const file = state.files[state.tab];
      note.textContent = file ? `First ${file.sample.length} rows of ${file.name}` : "";
    }
  }

  function renderRuns() {
    const body = $("runs").tBodies[0];
    body.replaceChildren();
    $("runsEmpty").hidden = state.runs.length > 0;
    const top = Math.max(1, ...state.runs.map((run) => run.peak));
    for (const run of state.runs) {
      const tr = el("tr");
      tr.append(el("td", "", new Date(run.started_at * 1000).toLocaleTimeString()));
      tr.append(el("td", "", MODE_LABELS[run.mode] || run.mode));
      tr.append(el("td", "", run.strategy_label));
      tr.append(el("td", "num", num.format(run.out)));
      tr.append(el("td", "num", durationText(run.elapsed)));
      tr.append(el("td", "num", num.format(run.rows_per_sec)));
      const memory = el("td");
      const cell = el("div", "mem-cell");
      const bar = el("div", "mem-bar");
      const fill = el("div");
      fill.style.width = `${pct(run.peak, top)}%`;
      bar.append(fill);
      cell.append(bar, el("span", "", `${num.format(Math.round(run.peak / MB))} MB`));
      memory.append(cell);
      tr.append(memory);
      const stateCell = el("td");
      stateCell.append(el("span", `state-dot state-${run.state}`), document.createTextNode({ done: "Done", cancelled: "Stopped", error: "Failed" }[run.state] || run.state));
      tr.append(stateCell);
      body.append(tr);
    }
  }

  // ---------------------------------------------------------------- wire

  for (const side of ["a", "b"]) {
    const input = $(side === "a" ? "pathA" : "pathB");
    input.addEventListener("change", () => inspect(side));
    input.addEventListener("keydown", (e) => { if (e.key === "Enter") { e.preventDefault(); inspect(side); } });
  }

  for (const button of document.querySelectorAll("[data-browse]")) {
    button.addEventListener("click", async () => {
      const side = button.dataset.browse;
      button.disabled = true;
      setMeta(side, "Choose a file in the dialog that opened on this computer…");
      try {
        const picked = await api("/api/pick", {});
        if (picked.path) {
          $(side === "a" ? "pathA" : "pathB").value = picked.path;
          state.files[side] = null;
          await inspect(side);
        } else if (state.files[side]) {
          state.files[side] = null;
          await inspect(side);
        } else {
          setMeta(side, "CSV, TSV, JSONL or Excel");
        }
      } catch (err) {
        setMeta(side, err.message, "error");
      }
      button.disabled = false;
    });
  }

  $("demoBtn").addEventListener("click", async () => {
    const button = $("demoBtn");
    const rows = Number($("demoRows").value);
    button.disabled = true;
    button.textContent = "Generating…";
    try {
      const demo = await api("/api/demo", { rows, sorted: $("demoSorted").checked });
      $("pathA").value = demo.a;
      $("pathB").value = demo.b;
      state.files.a = state.files.b = null;
      state.keyTouched = state.pairsTouched = false;
      $("demoNote").textContent = demo.note;
      $("demoNote").hidden = false;
      await Promise.all([inspect("a"), inspect("b")]);
    } catch (err) {
      showBanner(err.message);
    }
    button.textContent = "Generate";
    button.disabled = state.running;
  });

  $("keyA").addEventListener("change", () => { state.keyTouched = true; refresh(); });
  $("keyB").addEventListener("change", () => { state.keyTouched = true; refresh(); });
  $("strategy").addEventListener("change", refresh);
  $("addPair").addEventListener("click", addPair);
  $("runBtn").addEventListener("click", run);
  $("bannerClose").addEventListener("click", () => { $("banner").hidden = true; });

  $("modeList").addEventListener("change", (event) => {
    state.mode = event.target.value;
    if (state.mode === "differ" && !state.pairs.length && state.files.a && state.files.b) {
      state.pairs = defaultPairs();
      if (!state.pairs.length) addPair();
      renderPairs();
    }
    refresh();
  });

  for (const button of document.querySelectorAll(".tab")) {
    button.addEventListener("click", () => selectTab(button.dataset.tab));
  }

  document.addEventListener("keydown", (event) => {
    if ((event.ctrlKey || event.metaKey) && event.key === "Enter") {
      event.preventDefault();
      if (!state.running) run();
    }
  });

  async function boot() {
    for (const side of ["a", "b"]) {
      const saved = localStorage.getItem(`fc.path.${side}`);
      if (saved) $(side === "a" ? "pathA" : "pathB").value = saved;
    }
    renderTable();
    renderRuns();
    refresh();
    await Promise.all([inspect("a"), inspect("b")]);
    try {
      const data = await api("/api/runs");
      state.runs = data.runs || [];
      renderRuns();
      if (data.running) {
        resetMonitor();
        attach(data.running);
      }
    } catch (err) {
      showBanner(err.message);
    }
  }

  boot();
})();
