(() => {
  "use strict";

  // The wizard: files, a question, a result. Every run goes through the
  // library's Engine on the server; nothing here decides how it runs.

  const $ = (id) => document.getElementById(id);
  const num = new Intl.NumberFormat("en-US");
  const compact = new Intl.NumberFormat("en-US", { notation: "compact", maximumFractionDigits: 1 });
  const MB = 1048576;
  const MAX_ROWS_SHOWN = 300;
  const MAX_POINTS = 800;
  const COLORS = { out: "#3fae7b", mem: "#9a80e6" };

  function sideColor(series) {
    return COLORS[series] || "#c3c7d1";
  }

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
    const node = el("span", "side-badge", side.toUpperCase());
    node.style.background = sideColor(side);
    return node;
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
      this.empty = el("p", "chart-empty", "No data yet. Run a query.");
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
          c.fillStyle = sideColor(color);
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
        c.strokeStyle = sideColor(color);
        c.lineWidth = 2;
        c.lineJoin = "round";
        c.lineCap = "round";
        c.stroke();
        c.lineTo(g.x(this.points[j].t), base);
        c.lineTo(g.x(this.points[from].t), base);
        c.closePath();
        c.globalAlpha = 0.1;
        c.fillStyle = sideColor(color);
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
        c.fillStyle = sideColor(p.c);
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
      showTooltip(event, sideColor(p.c), this.opt.value(p.v), `${this.opt.label(p)} at ${p.t.toFixed(1)} s`);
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
    name: "Rows returned per second",
    tick: (v) => compact.format(v),
    value: (v) => `${num.format(Math.round(v))} rows/s`,
    label: () => "rows returned",
  });
  const memChart = new LineChart($("chartMem"), {
    name: "Memory in megabytes",
    tick: (v) => num.format(Math.round(v)),
    value: (v) => `${num.format(Math.round(v))} MB`,
    label: () => "private memory",
  });

  // ------------------------------------------------------------------ state

  const STORE = "sse.wizard";
  const MAX_FILES = 12;
  const RESERVED = new Set(["select", "from", "where", "join", "left", "right", "inner", "outer", "on", "as", "and", "or",
    "not", "in", "is", "null", "order", "group", "by", "table", "index", "key", "values", "set", "all", "any", "case",
    "end", "user", "limit", "desc", "asc", "true", "false", "union", "having", "like", "between", "exists", "default"]);
  const OPS = [
    ["=", "is the same as"], ["!=", "differs from"], [">", "is greater than"], ["<", "is less than"],
    [">=", "is at least"], ["<=", "is at most"], ["contains", "contains"], ["lacks", "does not contain"], ["starts", "starts with"], ["ends", "ends with"],
    ["empty", "is empty"], ["filled", "is not empty"],
  ];
  // Searches inside the text, written with LIKE.
  const LIKE = {
    contains: (text) => `LIKE '%${text}%'`,
    lacks: (text) => `NOT LIKE '%${text}%'`,
    starts: (text) => `LIKE '${text}%'`,
    ends: (text) => `LIKE '%${text}'`,
  };

  const state = {
    step: 1,
    files: [],            // one slot per file
    preview: 0,
    config: { native: false, ask: { configured: false, model: "" } },
    pane: "ask",          // "ask" or "build"
    builder: { signature: "", matches: [], main: 0, kind: "both", missing: [], missingAny: false,
      conds: [], any: false, columns: [], touched: false },
    ideas: [],            // column pairs that look alike, from the server
    source: "builder",    // who wrote the SQL in the box: builder, ask or hand
    writer: "",           // the model that wrote it, when source is ask
    check: null,
    asking: false,
    running: false,
    job: null,
    stream: null,
    start: null,
    lastTick: null,
    ran: null,            // the query and code of the run on screen
    tab: "result",
    result: { columns: [], rows: [], total: 0 },
    runs: [],
  };

  function newSlot(path, name, sheet) {
    return { path: path || "", name: name || "", nameTouched: Boolean(name), sheet: sheet || "", info: null, token: 0, error: "" };
  }

  function loaded() {
    return state.files.filter((slot) => slot.info && slot.name.trim());
  }

  function tableName(path, taken) {
    let base = path.split(/[\\/]/).pop().replace(/\.[^.]+$/, "").toLowerCase().replace(/[^a-z0-9_]+/g, "_").replace(/^_+|_+$/g, "");
    base = base.replace(/_?\d{4,}$/, "") || "t";      // drop a trailing row count or date
    if (/^\d/.test(base)) base = `t_${base}`;
    if (RESERVED.has(base)) base = `${base}_file`;
    let name = base;
    for (let n = 2; taken.has(name); n++) name = `${base}_${n}`;
    return name;
  }

  function showBanner(text) {
    $("bannerText").textContent = text;
    $("banner").hidden = false;
  }

  function save() {
    localStorage.setItem(STORE, JSON.stringify({
      step: Math.min(state.step, 2),
      files: state.files.filter((slot) => slot.path).map((slot) => ({ path: slot.path, name: slot.name, sheet: slot.sheet })),
      pane: state.pane,
      builder: state.builder,
      ideas: state.ideas,
      source: state.source,
      writer: state.writer,
      sql: $("sql").value,
      question: $("question").value,
    }));
  }

  // ------------------------------------------------------------------ steps

  function canOpen(step) {
    if (step === 1) return true;
    if (step === 2) return loaded().length > 0;
    return Boolean(state.start) || state.running;
  }

  function go(step) {
    if (!canOpen(step)) return;
    state.step = step;
    for (const n of [1, 2, 3]) $(`step${n}`).hidden = n !== step;
    document.title = `${["Files", "Question", "Result"][step - 1]} · streaming-sql-engine`;
    renderStepper();
    if (step === 2) enterQuestion();
    if (step === 3) { rateChart.draw(); memChart.draw(); }
    window.scrollTo(0, 0);
    save();
  }

  function renderStepper() {
    for (const tab of document.querySelectorAll(".step-tab")) {
      const step = Number(tab.dataset.step);
      tab.disabled = !canOpen(step);
      if (step === state.step) tab.setAttribute("aria-current", "step");
      else tab.removeAttribute("aria-current");
      tab.dataset.done = String(step < state.step);
    }
  }

  // ------------------------------------------------------------------ files

  function renderFiles() {
    const host = $("files");
    host.replaceChildren();
    state.files.forEach((slot, index) => {
      const item = el("li", "file");
      const top = el("div", "file-top");

      const nameWrap = el("label", "file-name");
      nameWrap.append(el("span", "label", "Short name"));
      const name = el("input", "input mono");
      name.value = slot.name;
      name.spellcheck = false;
      name.addEventListener("input", () => {
        slot.name = name.value.trim();
        slot.nameTouched = true;
        describe(slot);
        filesChanged();
      });
      nameWrap.append(name);

      const where = el("div", "file-where");
      const fileName = slot.path.split(/[\\/]/).pop();
      where.append(el("strong", "", fileName), el("span", "file-path mono", slot.path));
      where.title = slot.path;

      const remove = el("button", "btn btn-quiet btn-icon");
      remove.type = "button";
      remove.setAttribute("aria-label", `Remove ${fileName}`);
      remove.title = "Remove";
      remove.innerHTML = '<svg class="icon" aria-hidden="true"><use href="#i-x"/></svg>';
      remove.addEventListener("click", () => {
        state.files.splice(index, 1);
        state.preview = 0;
        renderFiles();
        filesChanged();
      });
      top.append(nameWrap, where, remove);

      const facts = el("div", "file-facts");
      slot.meta = el("p", "meta");
      slot.sheetSelect = el("select", "select");
      slot.sheetSelect.setAttribute("aria-label", `Sheet of ${fileName}`);
      slot.sheetSelect.hidden = true;
      slot.sheetSelect.addEventListener("change", () => { slot.sheet = slot.sheetSelect.value; inspect(slot); });
      facts.append(slot.meta, slot.sheetSelect);

      slot.chips = el("ul", "chips cols");
      slot.nameInput = name;
      item.append(top, facts, slot.chips);
      host.append(item);
      describe(slot);
    });
    $("filesEmpty").hidden = state.files.length > 0;
    renderPreview();
    refreshFiles();
  }

  function describe(slot) {
    if (!slot.meta) return;
    slot.chips.replaceChildren();
    slot.nameInput.removeAttribute("aria-invalid");
    if (slot.error) {
      slot.meta.textContent = slot.error;
      slot.meta.dataset.state = "error";
      return;
    }
    const info = slot.info;
    if (!info) {
      slot.meta.textContent = "Reading the file…";
      slot.meta.dataset.state = "";
      return;
    }
    const rows = info.rows_exact ? num.format(info.rows) : `about ${num.format(info.rows)}`;
    const kind = { csv: "CSV", jsonl: "JSONL", excel: "Excel" }[info.format] || info.format;
    slot.meta.textContent = `${kind} · ${fileSize(info.size)} · ${rows} rows · ${info.columns.length} columns`;
    slot.meta.dataset.state = "ok";
    const problem = nameProblem(slot);
    if (problem) {
      slot.meta.textContent = problem;
      slot.meta.dataset.state = "error";
      slot.nameInput.setAttribute("aria-invalid", "true");
    }
    slot.sheetSelect.hidden = info.sheets.length < 2;
    if (info.sheets.length > 1) {
      slot.sheetSelect.replaceChildren(...info.sheets.map((sheet) => {
        const option = el("option", "", `Sheet: ${sheet}`);
        option.value = sheet;
        return option;
      }));
      slot.sheetSelect.value = info.sheet;
    }
    for (const column of info.columns) slot.chips.append(el("li", "chip-static mono", column));
  }

  function nameProblem(slot) {
    const name = slot.name.trim();
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(name)) return "The short name can use letters, digits and _, and starts with a letter.";
    if (RESERVED.has(name.toLowerCase())) return `"${name}" is a word of the query language. Choose another short name.`;
    if (state.files.some((other) => other !== slot && other.name.trim().toLowerCase() === name.toLowerCase())) {
      return `Two files are called "${name}". Give each its own short name.`;
    }
    return "";
  }

  async function inspect(slot) {
    const token = ++slot.token;
    slot.info = null;
    slot.error = "";
    describe(slot);
    refreshFiles();
    try {
      const info = await api("/api/inspect", { path: slot.path.trim(), sheet: slot.sheet });
      if (token !== slot.token) return;
      slot.info = info;
      slot.path = info.path;
      slot.sheet = info.sheet || "";
      if (!slot.nameTouched || !slot.name.trim()) {
        const taken = new Set(state.files.filter((other) => other !== slot).map((other) => other.name.trim()));
        let seed = info.path;
        if (info.sheets.length > 1 && state.files.some((other) => other !== slot && other.path === info.path)) seed = info.sheet;
        slot.name = tableName(seed, taken);
        if (slot.nameInput) slot.nameInput.value = slot.name;
      }
    } catch (err) {
      if (token !== slot.token) return;
      slot.error = err.message;
    }
    describe(slot);
    renderPreview();
    filesChanged();
  }

  function addPaths(paths) {
    const fresh = [];
    for (const raw of paths) {
      const path = String(raw).trim().replace(/^"|"$/g, "");
      if (!path) continue;
      if (state.files.length >= MAX_FILES) { showBanner(`The app works with up to ${MAX_FILES} files at a time.`); break; }
      const slot = newSlot(path);
      state.files.push(slot);
      fresh.push(slot);
    }
    if (!fresh.length) return;
    renderFiles();
    fresh.forEach((slot) => inspect(slot));
  }

  function refreshFiles() {
    const ready = loaded();
    const reading = state.files.some((slot) => !slot.info && !slot.error);
    const broken = state.files.filter((slot) => slot.error || (slot.info && nameProblem(slot)));
    $("next1").disabled = !ready.length || reading || broken.length > 0;
    $("foot1Note").textContent = reading ? "Reading the files…"
      : broken.length ? "Fix or remove the file marked in red to continue."
      : !ready.length ? "Add at least one file to continue."
      : ready.length === 1 ? "One file ready. Add another to compare or join them."
      : `${ready.length} files ready.`;
    renderStepper();
  }

  function renderPreview() {
    const ready = state.files.filter((slot) => slot.info);
    $("previewPanel").hidden = !ready.length;
    if (!ready.length) return;
    if (state.preview >= ready.length) state.preview = 0;
    const tabs = $("previewTabs");
    tabs.replaceChildren();
    ready.forEach((slot, index) => {
      const tab = el("button", "tab", slot.name || slot.info.name);
      tab.type = "button";
      tab.setAttribute("role", "tab");
      tab.setAttribute("aria-selected", String(index === state.preview));
      tab.addEventListener("click", () => { state.preview = index; renderPreview(); });
      tabs.append(tab);
    });
    const info = ready[state.preview].info;
    $("previewNote").textContent = `First ${info.sample.length} rows of ${info.name}${info.sheet ? `, sheet ${info.sheet}` : ""}`;
    fillGrid($("previewGrid"), info.columns, info.sample);
  }

  function fillGrid(grid, columns, rows) {
    const head = el("tr");
    for (const column of columns) {
      const th = el("th", "", column);
      th.scope = "col";
      head.append(th);
    }
    grid.tHead.replaceChildren(head);
    grid.tBodies[0].replaceChildren(...rows.map(bodyRow));
  }

  function bodyRow(values) {
    const tr = el("tr");
    for (const value of values) {
      const empty = value === null || value === undefined;
      const td = el("td", empty ? "null" : "", empty ? "empty" : String(value));
      tr.append(td);
    }
    return tr;
  }

  // The set of files changed: the builder starts again from sensible defaults.
  let ideaToken = 0;

  function signature() {
    return loaded().map((slot) => `${slot.info.path}|${slot.sheet}|${slot.name}|${slot.info.columns.join(",")}`).join("\n");
  }

  function filesChanged() {
    refreshFiles();
    save();
    if (state.files.some((slot) => !slot.info && !slot.error)) return;
    const now = signature();
    if (now === state.builder.signature) return;
    const tables = loaded();
    const first = tables[0];
    const builder = state.builder;
    builder.signature = now;
    if (!first) {
      builder.matches = [];
      builder.conds = [];
      builder.columns = [];
      state.ideas = [];
      $("sql").value = "";
      state.check = null;
      save();
      return;
    }
    builder.matches = tables.slice(1).map((table) => {
      const shared = first.info.columns.find((column) => table.info.columns.includes(column));
      return { lt: 0, lc: shared || first.info.columns[0], rc: shared || table.info.columns[0] };
    });
    builder.conds = [];
    builder.touched = false;
    builder.main = 0;
    builder.missing = tables.slice(1).map((_, index) => index + 1);
    builder.missingAny = false;
    if (tables.length < 2) builder.kind = "both";
    defaultColumns();
    state.ideas = [];
    state.check = null;
    if (state.source === "builder" || !$("sql").value.trim()) writeFromBuilder();
    else scheduleCheck();
    if (tables.length > 1) suggest(now);
    if (state.step === 2) renderBuilder();
  }

  async function suggest(forSignature) {
    const token = ++ideaToken;
    try {
      const answer = await api("/api/suggest", { tables: loaded().map((slot) => ({ path: slot.info.path, sheet: slot.sheet })) });
      if (token !== ideaToken || forSignature !== state.builder.signature) return;
      const ideas = [];
      answer.matches.forEach((match, index) => {
        if (match.key) state.builder.matches[index] = { lt: 0, lc: match.key.a, rc: match.key.b };
        for (const pair of match.pairs) ideas.push({ ta: 0, a: pair.a, tb: index + 1, b: pair.b });
      });
      for (const other of answer.others || []) {
        for (const pair of other.pairs) ideas.push({ ta: other.left, a: pair.a, tb: other.right, b: pair.b });
      }
      state.ideas = ideas;
      if (!state.builder.touched) defaultColumns();
      if (state.source === "builder") writeFromBuilder();
      if (state.step === 2) renderBuilder();
    } catch (err) {
      // The defaults stand: the same column name, or the first column.
    }
  }

  function defaultColumns() {
    const tables = loaded();
    const builder = state.builder;
    const picked = [];
    const add = (table, column) => {
      if (!picked.some((entry) => entry.t === table && entry.c === column)) picked.push({ t: table, c: column });
    };
    if (!tables.length) { builder.columns = []; return; }
    const lead = tables[builder.main] ? builder.main : 0;
    const joins = joinPlan();
    const first = joins.find((join) => join.p === lead);
    if (first) add(lead, first.pc);
    for (const column of tables[lead].info.columns.slice(0, 4)) add(lead, column);
    if (builder.kind === "both" || builder.kind === "left") {
      for (const join of joins) {
        const liked = state.ideas.filter((idea) => idea.tb === join.c).map((idea) => idea.b)
          .concat(state.ideas.filter((idea) => idea.ta === join.c).map((idea) => idea.a));
        const rest = tables[join.c].info.columns.filter((column) => column !== join.cc && !liked.includes(column));
        for (const column of liked.concat(rest).slice(0, 2)) add(join.c, column);
      }
    }
    builder.columns = picked;
  }

  // ---------------------------------------------------------------- builder

  const ident = (name) => (/^[A-Za-z_][A-Za-z0-9_]*$/.test(name) && !RESERVED.has(name.toLowerCase()) ? name : "`" + name + "`");

  // The joins in the order the query needs them: starting from the main file,
  // each file is joined to one that is already there.
  function joinPlan() {
    const tables = loaded();
    const builder = state.builder;
    const main = tables[builder.main] ? builder.main : 0;
    const edges = builder.matches.map((match, index) => ({ a: match.lt, ac: match.lc, b: index + 1, bc: match.rc }));
    const joined = new Set([main]);
    const joins = [];
    for (let moved = true; moved;) {
      moved = false;
      for (const edge of edges) {
        if (joined.has(edge.a) && !joined.has(edge.b)) {
          joins.push({ p: edge.a, pc: edge.ac, c: edge.b, cc: edge.bc });
          joined.add(edge.b);
          moved = true;
        } else if (joined.has(edge.b) && !joined.has(edge.a)) {
          joins.push({ p: edge.b, pc: edge.bc, c: edge.a, cc: edge.ac });
          joined.add(edge.a);
          moved = true;
        }
      }
    }
    return joins;
  }

  function buildSql() {
    const tables = loaded();
    const builder = state.builder;
    if (!tables.length) return "";
    const name = (index) => tables[index].name.trim();
    const ref = (index, column) => `${name(index)}.${ident(column)}`;
    const has = (index, column) => tables[index] && tables[index].info.columns.includes(column);

    const columns = builder.columns.filter((entry) => has(entry.t, entry.c));
    if (!columns.length) return "";
    const seen = new Set();
    const select = columns.map((entry) => {
      const plain = !seen.has(entry.c);
      seen.add(entry.c);
      return plain ? ref(entry.t, entry.c) : `${ref(entry.t, entry.c)} AS ${ident(`${name(entry.t)}_${entry.c}`)}`;
    });

    const main = tables[builder.main] ? builder.main : 0;
    const lines = [`SELECT ${select.join(", ")}`, `FROM ${name(main)}`];
    const where = [];
    const word = builder.kind === "both" ? "JOIN" : "LEFT JOIN";
    const absent = [];
    for (const join of joinPlan()) {
      lines.push(`${word} ${name(join.c)} ON ${ref(join.p, join.pc)} = ${ref(join.c, join.cc)}`);
      if (builder.kind === "missing" && (tables.length === 2 || builder.missing.includes(join.c))) {
        absent.push(`${ref(join.c, join.cc)} IS NULL`);
      }
    }
    if (absent.length) {
      const any = builder.missingAny && absent.length > 1;
      where.push(any ? `(${absent.join(" OR ")})` : absent.join(" AND "));
    }

    const tests = [];
    for (const cond of builder.conds) {
      if (!has(cond.t, cond.c)) continue;
      const left = ref(cond.t, cond.c);
      if (cond.op === "empty") { tests.push(`${left} IS NULL`); continue; }
      if (cond.op === "filled") { tests.push(`${left} IS NOT NULL`); continue; }
      if (LIKE[cond.op]) {
        const text = String(cond.value || "").replace(/'/g, "''");
        if (text.trim()) tests.push(`${left} ${LIKE[cond.op](text)}`);
        continue;
      }
      if (cond.with === "column") {
        if (has(cond.rt, cond.rc)) tests.push(`${left} ${cond.op} ${ref(cond.rt, cond.rc)}`);
        continue;
      }
      const value = String(cond.value || "").trim();
      if (!value) continue;
      tests.push(`${left} ${cond.op} ${/^-?\d+(\.\d+)?$/.test(value) ? value : "'" + value.replace(/'/g, "''") + "'"}`);
    }
    if (tests.length) {
      const joined = tests.join(builder.any ? " OR " : " AND ");
      where.push(builder.any && tests.length > 1 && where.length ? `(${joined})` : joined);
    }
    if (where.length) lines.push(`WHERE ${where.join(" AND ")}`);
    return lines.join("\n");
  }

  function writeFromBuilder() {
    state.source = "builder";
    $("sql").value = buildSql();
    sqlChanged();
  }

  function touched() {
    writeFromBuilder();
    renderBuilder();
  }

  function columnSelect(value, upTo, onChange, label, named) {
    // One <select> holding the columns of the files up to (and including) index upTo, or of one file only.
    const tables = loaded();
    const select = el("select", "select grow");
    select.setAttribute("aria-label", label);
    const range = Array.isArray(upTo) ? upTo : tables.map((_, index) => index).filter((index) => index <= upTo);
    for (const index of range) {
      const group = range.length > 1 ? el("optgroup") : select;
      if (range.length > 1) { group.label = tables[index].name; select.append(group); }
      for (const column of tables[index].info.columns) {
        const option = el("option", "", named || range.length > 1 ? `${tables[index].name} · ${column}` : column);
        option.value = `${index}\u0000${column}`;
        group.append(option);
      }
    }
    select.value = value;
    select.addEventListener("change", () => {
      const [index, column] = select.value.split("\u0000");
      onChange(Number(index), column);
    });
    return select;
  }

  function renderBuilder() {
    const tables = loaded();
    const builder = state.builder;
    if (!tables.length) return;
    const last = tables.length - 1;

    // Match
    $("matchBlock").hidden = tables.length < 2;
    const matches = $("matches");
    matches.replaceChildren();
    builder.matches.forEach((match, index) => {
      const row = el("div", "row row-match");
      row.append(
        columnSelect(`${match.lt}\u0000${match.lc}`, index, (t, c) => { match.lt = t; match.lc = c; touched(); },
          `Column to match ${tables[index + 1].name} with`, true),
        el("span", "row-word", "is the same as"),
        columnSelect(`${index + 1}\u0000${match.rc}`, [index + 1], (t, c) => { match.rc = c; touched(); },
          `Column of ${tables[index + 1].name}`, true));
      matches.append(row);
    });

    // Which rows
    $("kindBlock").hidden = tables.length < 2;
    $("mainBlock").hidden = tables.length < 2;
    if (!tables[builder.main]) builder.main = 0;
    $("mains").replaceChildren(...tables.map((table, index) => {
      const pill = el("button", "pill mono", table.name);
      pill.type = "button";
      pill.setAttribute("role", "radio");
      pill.setAttribute("aria-checked", String(builder.main === index));
      pill.addEventListener("click", () => {
        builder.main = index;
        builder.missing = tables.map((_, other) => other).filter((other) => other !== index);
        if (!builder.touched) defaultColumns();
        touched();
      });
      return pill;
    }));
    const first = tables[builder.main].name;
    const rest = tables.map((_, index) => index).filter((index) => index !== builder.main);
    builder.missing = builder.missing.filter((index) => rest.includes(index));
    const kinds = [["both", `Rows found in ${tables.length === 2 ? "both files" : "every file"}`],
      ["left", `Every row of ${first}, with what matches`],
      ["missing", tables.length === 2 ? `Rows of ${first} missing from ${tables[rest[0]].name}` : `Rows of ${first} missing from…`]];

    const missingRow = $("missingRow");
    missingRow.hidden = !(builder.kind === "missing" && tables.length > 2);
    missingRow.replaceChildren();
    if (!missingRow.hidden) {
      if (!builder.missing.length) builder.missing = rest.slice();
      missingRow.append(el("span", "row-word", "missing from"));
      for (const index of rest) {
        const chip = el("button", "chip mono", tables[index].name);
        chip.type = "button";
        const on = builder.missing.includes(index);
        chip.setAttribute("aria-pressed", String(on));
        chip.addEventListener("click", () => {
          if (on && builder.missing.length === 1) return;      // at least one file stays chosen
          builder.missing = on ? builder.missing.filter((other) => other !== index) : builder.missing.concat(index);
          touched();
        });
        missingRow.append(chip);
      }
      if (builder.missing.length > 1) {
        const how = el("select", "select");
        how.setAttribute("aria-label", "Missing from all of the chosen files, or from at least one");
        for (const [value, label] of [["all", "all of them"], ["any", "at least one of them"]]) {
          const option = el("option", "", label);
          option.value = value;
          how.append(option);
        }
        how.value = builder.missingAny ? "any" : "all";
        how.addEventListener("change", () => { builder.missingAny = how.value === "any"; touched(); });
        missingRow.append(how);
      }
    }
    $("kinds").replaceChildren(...kinds.map(([value, label]) => {
      const pill = el("button", "pill", label);
      pill.type = "button";
      pill.setAttribute("role", "radio");
      pill.setAttribute("aria-checked", String(builder.kind === value));
      pill.addEventListener("click", () => {
        builder.kind = value;
        if (!builder.touched) defaultColumns();
        touched();
      });
      return pill;
    }));

    // Conditions
    const ideas = $("condIdeas");
    ideas.replaceChildren();
    for (const idea of state.ideas) {
      if (!tables[idea.ta] || !tables[idea.tb]) continue;
      const used = builder.conds.some((cond) => cond.t === idea.ta && cond.c === idea.a && cond.rt === idea.tb && cond.rc === idea.b);
      if (used) continue;
      const pill = el("button", "pill pill-idea");
      pill.type = "button";
      pill.innerHTML = '<svg class="icon" aria-hidden="true"><use href="#i-plus"/></svg>';
      pill.append(tables.length > 2
        ? `${tables[idea.ta].name}'s ${idea.a} differs from ${tables[idea.tb].name}'s ${idea.b}`
        : `${idea.a} differs from ${tables[idea.tb].name}'s ${idea.b}`);
      pill.addEventListener("click", () => {
        builder.conds.push({ t: idea.ta, c: idea.a, op: "!=", with: "column", rt: idea.tb, rc: idea.b, value: "" });
        // The two compared columns go side by side at the end of the result.
        const pair = [{ t: idea.ta, c: idea.a }, { t: idea.tb, c: idea.b }];
        builder.columns = builder.columns
          .filter((entry) => !pair.some((one) => one.t === entry.t && one.c === entry.c)).concat(pair);
        if (builder.kind === "missing") builder.kind = "both";
        touched();
      });
      ideas.append(pill);
    }
    ideas.hidden = !ideas.children.length;

    const conds = $("conds");
    conds.replaceChildren();
    builder.conds.forEach((cond, index) => {
      const row = el("div", "row");
      const op = el("select", "select");
      op.setAttribute("aria-label", "Comparison");
      for (const [value, label] of OPS) {
        const option = el("option", "", label);
        option.value = value;
        op.append(option);
      }
      op.value = cond.op;
      op.addEventListener("change", () => { cond.op = op.value; touched(); });
      row.append(columnSelect(`${cond.t}\u0000${cond.c}`, last, (t, c) => { cond.t = t; cond.c = c; touched(); }, "Column to test"), op);

      if (cond.op !== "empty" && cond.op !== "filled") {
        const against = el("select", "select");
        against.setAttribute("aria-label", "Compare with a value or with another column");
        for (const [value, label] of [["value", "this value"], ["column", "the column"]]) {
          const option = el("option", "", label);
          option.value = value;
          against.append(option);
        }
        const search = Boolean(LIKE[cond.op]);   // looks inside the text: a value, never a column
        against.value = cond.with;
        against.addEventListener("change", () => {
          cond.with = against.value;
          if (cond.with === "column" && !(tables[cond.rt] && tables[cond.rt].info.columns.includes(cond.rc))) {
            cond.rt = last;
            cond.rc = tables[last].info.columns[0];
          }
          touched();
        });
        if (!search) row.append(against);
        if (!search && cond.with === "column") {
          row.append(columnSelect(`${cond.rt}\u0000${cond.rc}`, last, (t, c) => { cond.rt = t; cond.rc = c; touched(); }, "Column to compare with"));
        } else {
          const value = el("input", "input grow");
          value.value = cond.value || "";
          value.placeholder = "a number or some text";
          value.setAttribute("aria-label", "Value to compare with");
          value.addEventListener("input", () => { cond.value = value.value; writeFromBuilder(); });
          if (search) {
            value.placeholder = "some text";
            value.title = "Upper and lower case differ. % stands for any text and _ for any one character.";
          }
          row.append(value);
        }
      }
      const remove = el("button", "btn btn-quiet btn-icon");
      remove.type = "button";
      remove.setAttribute("aria-label", "Remove this condition");
      remove.innerHTML = '<svg class="icon" aria-hidden="true"><use href="#i-x"/></svg>';
      remove.addEventListener("click", () => { builder.conds.splice(index, 1); touched(); });
      row.append(remove);
      conds.append(row);
    });
    $("anyWrap").hidden = builder.conds.length < 2;
    $("condAny").value = builder.any ? "any" : "all";

    // Columns
    const host = $("columns");
    host.replaceChildren();
    tables.forEach((table, index) => {
      const group = el("div", "col-group");
      group.append(el("span", "label", table.name));
      const chips = el("div", "chips");
      for (const column of table.info.columns) {
        const at = builder.columns.findIndex((entry) => entry.t === index && entry.c === column);
        const chip = el("button", "chip mono", column);
        chip.type = "button";
        chip.setAttribute("aria-pressed", String(at >= 0));
        chip.addEventListener("click", () => {
          if (at >= 0) builder.columns.splice(at, 1);
          else builder.columns.push({ t: index, c: column });
          builder.touched = true;
          touched();
        });
        chips.append(chip);
      }
      group.append(chips);
      host.append(group);
    });
  }

  // ------------------------------------------------------------ the question

  function setPane(pane) {
    state.pane = pane;
    $("askPane").hidden = pane !== "ask";
    $("buildPane").hidden = pane !== "build";
    $("modeAsk").setAttribute("aria-selected", String(pane === "ask"));
    $("modeBuild").setAttribute("aria-selected", String(pane === "build"));
    if (pane === "build") renderBuilder();
    save();
  }

  function enterQuestion() {
    const tables = loaded();
    const names = tables.map((slot) => slot.name);
    $("step2Lead").textContent = tables.length === 1
      ? `You are working with ${names[0]}. Filter its rows and choose the columns you want.`
      : `You are working with ${names.slice(0, -1).join(", ")} and ${names[names.length - 1]}. Say how they belong together and which rows you want.`;
    $("askOn").hidden = !state.config.ask.configured;
    $("askOff").hidden = state.config.ask.configured;
    $("askNote").textContent = `Your question and the names of your columns go to OpenAI (${state.config.ask.model}). The rows of your files are never sent.`;
    renderExamples();
    setPane(state.pane);
    if (!$("sql").value.trim()) writeFromBuilder();
    else if (!state.check) scheduleCheck(0);
    renderSource();
    refreshQuestion();
  }

  function renderExamples() {
    const tables = loaded();
    const host = $("askExamples");
    host.replaceChildren();
    if (tables.length < 2) return;
    const [a, b] = tables.map((slot) => slot.name);
    const idea = state.ideas.find((one) => /price|cost|amount|qty|quantity|stock/i.test(one.a)) || state.ideas[0];
    const examples = [`Rows of ${a} that are missing from ${b}`, `Everything in ${a} with the matching row of ${b}`];
    if (idea) examples.unshift(`Rows where ${tables[idea.ta].name}'s ${idea.a} differs from ${tables[idea.tb].name}'s ${idea.b}`);
    if (tables.length > 2) examples.push(`Rows of ${a} that are in none of the other files`);
    for (const text of examples) {
      const chip = el("button", "pill", text);
      chip.type = "button";
      chip.addEventListener("click", () => { $("question").value = text; refreshQuestion(); save(); $("question").focus(); });
      host.append(chip);
    }
  }

  function renderSource() {
    $("sql").rows = Math.max(5, Math.min(16, $("sql").value.split(/\n/).length + 1));
    $("sqlSource").textContent = state.source === "ask" ? `Written by ${state.writer || "OpenAI"} from your words. You can edit it.`
      : state.source === "hand" ? "Edited by hand. Using the buttons again replaces it."
      : "Written from your choices. You can edit it.";
  }

  function body(extra) {
    return Object.assign({
      tables: loaded().map((slot) => ({ name: slot.name.trim(), path: slot.info.path, sheet: slot.sheet, mode: "file" })),
      sql: $("sql").value,
    }, extra);
  }

  let checkTimer = 0;
  let checkToken = 0;

  function sqlChanged() {
    state.check = null;
    renderSource();
    refreshQuestion();
    save();
    scheduleCheck();
  }

  function scheduleCheck(delay) {
    clearTimeout(checkTimer);
    checkTimer = setTimeout(check, delay === undefined ? 300 : delay);
  }

  function setNote(text, kind) {
    $("sqlNote").textContent = text;
    $("sqlNote").dataset.state = kind || "";
  }

  async function check() {
    const token = ++checkToken;
    if (!loaded().length) return;
    if (!$("sql").value.trim()) {
      setNote(state.source === "builder" ? "Choose at least one column for the result." : "Describe what you want, or pick with buttons.", "");
      return;
    }
    try {
      const verdict = await api("/api/query/check", body());
      if (token !== checkToken) return;
      state.check = verdict;
      if (verdict.ok) {
        const columns = verdict.columns.length;
        setNote(`Ready to run · ${columns} ${columns === 1 ? "column" : "columns"} in the result`, "ok");
      } else {
        setNote(verdict.error, "error");
      }
    } catch (err) {
      if (token !== checkToken) return;
      setNote(err.message, "error");
    }
    refreshQuestion();
  }

  function refreshQuestion() {
    $("run2").disabled = !(state.check && state.check.ok) || state.running;
    $("askBtn").disabled = state.asking || !$("question").value.trim();
  }

  async function ask() {
    if ($("askBtn").disabled) return;
    state.asking = true;
    $("askLabel").textContent = "Writing…";
    refreshQuestion();
    try {
      const answer = await api("/api/query/ask", body({ question: $("question").value }));
      $("sql").value = answer.sql;
      state.source = "ask";
      state.writer = answer.model;
      clearTimeout(checkTimer);
      ++checkToken;
      if (answer.check) {
        state.check = Object.assign({ ok: true }, answer.check);
        const columns = answer.check.columns.length;
        setNote(`Ready to run · ${columns} ${columns === 1 ? "column" : "columns"} in the result`, "ok");
      } else {
        state.check = { ok: false };
        setNote(`The query it wrote cannot run: ${answer.problem} Rephrase the question, or pick with buttons.`, "error");
      }
      renderSource();
      save();
    } catch (err) {
      showBanner(err.message);
    }
    state.asking = false;
    $("askLabel").textContent = "Write the query";
    refreshQuestion();
  }

  // ----------------------------------------------------------------- run

  function setStatus(text, kind) {
    const status = $("step3Title");
    status.textContent = text;
    status.dataset.state = kind || "idle";
  }

  function engineName(label) {
    if (!label) return "";
    const threads = /(\d+) threads?/.exec(label);
    return /^Rust/.test(label) ? `Rust engine${threads ? `, ${threads[1]} threads` : ""}` : "Python engine";
  }

  function setRunning(running) {
    state.running = running;
    $("runBtn").dataset.running = String(running);
    $("runIcon").setAttribute("href", running ? "#i-stop" : "#i-play");
    $("runLabel").textContent = running ? "Stop" : "Run again";
    $("back3").disabled = running;
    refreshQuestion();
    renderStepper();
  }

  function resetMonitor() {
    state.start = null;
    state.lastTick = null;
    state.result = { columns: [], rows: [], total: 0 };
    rateChart.reset();
    memChart.reset();
    for (const id of ["statOut", "statRate", "statMem", "statTime"]) $(id).textContent = "–";
    $("statTimeUnit").textContent = "s";
    $("statOutSub").textContent = "Starting…";
    $("statRateSub").textContent = "Rows returned per second";
    $("statMemSub").textContent = "Used by this run alone";
    $("statTimeSub").textContent = "Starting";
    $("downloadBtn").hidden = true;
    $("banner").hidden = true;
  }

  async function run() {
    if (state.running) {
      if (state.job) api(`/api/jobs/${state.job}/cancel`, {}).catch((err) => showBanner(err.message));
      return;
    }
    if (!(state.check && state.check.ok)) { go(2); return; }
    state.ran = { sql: $("sql").value.trim(), code: state.check.code };
    resetMonitor();
    state.start = { pending: true };
    state.tab = "result";
    setRunning(true);
    go(3);
    renderTabs();
    renderTable();
    setStatus("Starting…", "running");
    try {
      const job = await api("/api/query/run", body());
      attach(job.id);
    } catch (err) {
      setRunning(false);
      setStatus("The run did not start", "error");
      showBanner(err.message);
    }
  }

  function attach(id) {
    state.job = id;
    setRunning(true);
    const stream = new EventSource(`/api/jobs/${id}/events`);
    state.stream = stream;
    stream.onmessage = (message) => handle(JSON.parse(message.data));
    stream.onerror = () => {
      if (state.stream !== stream) return;
      stream.close();
      state.stream = null;
      if (state.running) {
        setRunning(false);
        setStatus("Lost the connection to the app", "error");
        showBanner("The connection to the app was lost. Check that it is still running in your terminal.");
      }
    };
  }

  function handle(event) {
    if (event.type === "start") onStart(event);
    else if (event.type === "tick") onTick(event);
    else if (event.type === "done") { onTick(Object.assign({ rows: [], rss: event.peak, phase: "done" }, event)); finish("done", event.run); }
    else if (event.type === "cancelled") finish("cancelled", event.run);
    else if (event.type === "error") { showBanner(event.message); finish("error"); }
  }

  function onStart(event) {
    state.start = event;
    state.result = { columns: event.columns, rows: [], total: 0 };
    if (!state.ran) state.ran = { sql: event.sql || "", code: "" };
    renderTabs();
    renderTable();
  }

  function onTick(tick) {
    if (!state.start || state.start.pending) return;
    const before = state.lastTick;
    state.lastTick = tick;

    $("statOut").textContent = num.format(tick.out);
    $("statOutSub").textContent = tick.how_label ? engineName(tick.how_label) : "Preparing";
    const time = duration(tick.elapsed);
    $("statTime").textContent = time.value;
    $("statTimeUnit").textContent = time.unit;
    $("statMem").textContent = num.format(Math.round(tick.rss / MB));

    if (tick.phase === "preparing") {
      $("statTimeSub").textContent = "Reading the files";
      setStatus("Reading the files…", "running");
    } else if (tick.phase === "returning") {
      $("statTimeSub").textContent = "Finding rows";
      setStatus(`Finding rows · ${num.format(tick.out)} so far`, "running");
    }

    if (before && tick.elapsed > before.elapsed && tick.phase !== "done") {
      const rate = (tick.out - before.out) / (tick.elapsed - before.elapsed);
      $("statRate").textContent = num.format(Math.round(rate));
      rateChart.push({ t: tick.elapsed, v: Math.max(0, rate), c: "out" });
    }
    memChart.push({ t: tick.elapsed, v: tick.rss / MB, c: "mem" });
    if (!memChart.hline && state.start.baseline) memChart.hline = { v: state.start.baseline / MB, label: "before the run" };
    rateChart.draw();
    memChart.draw();

    state.result.total = tick.out;
    if (tick.rows && tick.rows.length) appendRows(tick.rows);
    updateTableNote();
  }

  function finish(outcome, summary) {
    if (state.stream) state.stream.close();
    state.stream = null;
    setRunning(false);
    const tick = state.lastTick;

    if (tick && state.start) {
      const elapsed = summary ? summary.elapsed : tick.elapsed;
      const average = summary ? summary.rows_per_sec : elapsed > 0 ? tick.out / elapsed : 0;
      const time = duration(elapsed);
      $("statTime").textContent = time.value;
      $("statTimeUnit").textContent = time.unit;
      $("statRate").textContent = num.format(Math.round(average));
      $("statRateSub").textContent = "Average over the run";
      if (!rateChart.points.length && average > 0) {
        rateChart.push({ t: elapsed, v: average, c: "out" });   // over before a second reading
        rateChart.draw();
      }
      $("statMem").textContent = num.format(Math.round((summary ? summary.peak : tick.peak) / MB));
      $("statMemSub").textContent = `Peak of the run · ${Math.round(state.start.baseline / MB)} MB before it started`;
    }

    if (outcome === "done" && tick) {
      setStatus(`${num.format(tick.out)} ${tick.out === 1 ? "row" : "rows"} found in ${durationText(tick.elapsed)}`, "done");
      $("statTimeSub").textContent = "Finished";
      $("downloadBtn").hidden = tick.out === 0;
      $("downloadBtn").href = `/api/jobs/${state.job}/download`;
    } else if (outcome === "cancelled") {
      setStatus("Stopped before the end", "idle");
      $("statTimeSub").textContent = "Stopped";
    } else {
      setStatus("The run failed", "error");
      $("statTimeSub").textContent = "Failed";
    }
    if (summary) {
      state.runs.unshift(summary);
      renderRuns();
    }
    renderTable();
  }

  // ------------------------------------------------------------ result table

  function renderTabs() {
    const host = $("tabs");
    host.replaceChildren();
    for (const [key, label] of [["result", "Result"], ["query", "The query"], ["code", "The same in Python"]]) {
      const tab = el("button", "tab", label);
      tab.type = "button";
      tab.setAttribute("role", "tab");
      tab.setAttribute("aria-selected", String(state.tab === key));
      tab.addEventListener("click", () => { state.tab = key; renderTabs(); renderTable(); });
      host.append(tab);
    }
  }

  function renderTable() {
    const grid = $("grid");
    const explain = $("explain");
    const empty = $("tableEmpty");
    const special = state.tab !== "result";
    grid.hidden = special;
    explain.hidden = !special;
    explain.replaceChildren();
    if (special) {
      empty.hidden = true;
      const text = state.ran ? (state.tab === "query" ? state.ran.sql : state.ran.code) : "";
      if (text) {
        explain.append(el("pre", "code-block", text));
        if (state.tab === "code") {
          const more = el("p", "explain-more");
          more.append("These few lines do what this app just did. ");
          const link = el("a", "", "Read the guide to the library");
          link.href = "/guide";
          more.append(link, ".");
          explain.append(more);
        }
      } else {
        explain.append(el("p", "empty", "Run a query from this screen to see it here."));
      }
      updateTableNote();
      return;
    }
    fillGrid(grid, state.result.columns, state.result.rows);
    empty.textContent = !state.start ? "Run a query to see its rows here."
      : state.running ? "Waiting for the first rows…" : "No rows match. Go back and loosen the question.";
    empty.hidden = state.result.rows.length > 0;
    updateTableNote();
  }

  function appendRows(rows) {
    const room = MAX_ROWS_SHOWN - state.result.rows.length;
    if (room <= 0) return;
    const fresh = rows.slice(0, room).map((row) => row.v);
    state.result.rows.push(...fresh);
    if (state.tab === "result") {
      $("grid").tBodies[0].append(...fresh.map(bodyRow));
      $("tableEmpty").hidden = state.result.rows.length > 0;
    }
  }

  function updateTableNote() {
    const note = $("tableNote");
    if (state.tab === "query") note.textContent = "What was asked of your files";
    else if (state.tab === "code") note.textContent = "With the streaming-sql-engine library";
    else {
      const shown = state.result.rows.length;
      note.textContent = !state.start || state.start.pending ? ""
        : state.result.total > shown ? `First ${num.format(shown)} of ${num.format(state.result.total)} rows. The CSV has them all.`
        : `${num.format(state.result.total)} ${state.result.total === 1 ? "row" : "rows"}`;
    }
  }

  function renderRuns() {
    const host = $("runs").tBodies[0];
    host.replaceChildren();
    const runs = state.runs.filter((run) => run.kind === "sql");
    $("runsPanel").hidden = runs.length < 2;
    const top = Math.max(1, ...runs.map((run) => run.peak));
    for (const run of runs) {
      const tr = el("tr");
      tr.append(el("td", "", new Date(run.started_at * 1000).toLocaleTimeString()));
      const query = el("td", "query-cell");
      const load = el("button", "link-cell mono", run.sql.replace(/\s+/g, " "));
      load.type = "button";
      load.title = run.sql;
      load.addEventListener("click", () => {
        $("sql").value = run.sql;
        state.source = "hand";
        sqlChanged();
        go(2);
      });
      query.append(load);
      tr.append(query);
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
      stateCell.append(el("span", `state-dot state-${run.state}`),
        document.createTextNode({ done: "Done", cancelled: "Stopped", error: "Failed" }[run.state] || run.state));
      tr.append(stateCell);
      host.append(tr);
    }
  }

  // ---------------------------------------------------------------- wire

  for (const tab of document.querySelectorAll(".step-tab")) tab.addEventListener("click", () => go(Number(tab.dataset.step)));
  $("bannerClose").addEventListener("click", () => { $("banner").hidden = true; });

  $("pickBtn").addEventListener("click", async () => {
    const button = $("pickBtn");
    button.disabled = true;
    try {
      const picked = await api("/api/pick", {});
      addPaths(picked.paths || []);
    } catch (err) {
      showBanner(err.message);
      $("pathInput").focus();
    }
    button.disabled = false;
  });

  function addTyped() {
    const input = $("pathInput");
    if (!input.value.trim()) { input.focus(); return; }
    addPaths([input.value]);
    input.value = "";
  }
  $("pathAdd").addEventListener("click", addTyped);
  $("pathInput").addEventListener("keydown", (event) => { if (event.key === "Enter") addTyped(); });

  $("demoBtn").addEventListener("click", async () => {
    const button = $("demoBtn");
    button.disabled = true;
    button.textContent = "Creating…";
    try {
      const demo = await api("/api/demo", { rows: Number($("demoRows").value), sorted: false, files: Number($("demoFiles").value) });
      state.files = demo.files.map((file) => newSlot(file.path, file.name));
      state.preview = 0;
      state.source = "builder";
      $("sql").value = "";
      renderFiles();
      await Promise.all(state.files.map((slot) => inspect(slot)));
      $("files").scrollIntoView({ block: "nearest", behavior: "smooth" });
    } catch (err) {
      showBanner(err.message);
    }
    button.textContent = "Create sample files";
    button.disabled = false;
  });

  $("next1").addEventListener("click", () => go(2));
  $("back2").addEventListener("click", () => go(1));
  $("back3").addEventListener("click", () => go(2));
  $("run2").addEventListener("click", run);
  $("runBtn").addEventListener("click", run);
  $("modeAsk").addEventListener("click", () => setPane("ask"));
  $("modeBuild").addEventListener("click", () => setPane("build"));
  $("askOffBuild").addEventListener("click", () => setPane("build"));
  $("askBtn").addEventListener("click", ask);
  $("addCond").addEventListener("click", () => {
    const tables = loaded();
    if (!tables.length) return;
    state.builder.conds.push({ t: 0, c: tables[0].info.columns[0], op: "=", with: "value", rt: tables.length - 1,
      rc: tables[tables.length - 1].info.columns[0], value: "" });
    touched();
  });
  $("condAny").addEventListener("change", () => { state.builder.any = $("condAny").value === "any"; touched(); });
  $("sql").addEventListener("input", () => { state.source = "hand"; sqlChanged(); });
  $("question").addEventListener("input", () => { save(); refreshQuestion(); });
  $("question").addEventListener("keydown", (event) => {
    if (event.key === "Enter" && !event.shiftKey && !event.ctrlKey && !event.metaKey) {
      event.preventDefault();
      ask();
    }
  });
  document.addEventListener("keydown", (event) => {
    if ((event.ctrlKey || event.metaKey) && event.key === "Enter" && state.step === 2 && !state.running) {
      event.preventDefault();
      run();
    }
  });

  async function boot() {
    let saved = {};
    try {
      saved = JSON.parse(localStorage.getItem(STORE) || "{}") || {};
    } catch (err) {
      saved = {};
    }
    const files = Array.isArray(saved.files) ? saved.files.filter((file) => file && file.path).slice(0, MAX_FILES) : [];
    state.files = files.map((file) => newSlot(file.path, file.name, file.sheet));
    if (saved.builder && Array.isArray(saved.builder.matches)) Object.assign(state.builder, saved.builder);
    const kept = state.builder;
    if (!Array.isArray(kept.missing)) kept.missing = [];
    if (kept.kind === "onlyA") { kept.kind = "missing"; kept.main = 0; kept.missing = kept.matches.map((_, index) => index + 1); }
    if (kept.kind === "onlyB") { kept.kind = "missing"; kept.main = 1; kept.missing = [0]; }
    if (!Number.isInteger(kept.main)) kept.main = 0;
    state.ideas = (Array.isArray(saved.ideas) ? saved.ideas : [])
      .map((idea) => (idea.table === undefined ? idea : { ta: 0, a: idea.a, tb: idea.table, b: idea.b }));
    state.source = ["builder", "ask", "hand"].includes(saved.source) ? saved.source : "builder";
    state.writer = saved.writer || "";
    $("sql").value = saved.sql || "";
    $("question").value = saved.question || "";
    renderFiles();
    renderTabs();
    renderTable();
    renderStepper();

    try {
      state.config = await api("/api/query/config");
    } catch (err) {
      showBanner(err.message);
    }
    state.pane = ["ask", "build"].includes(saved.pane) ? saved.pane : state.config.ask.configured ? "ask" : "build";
    if (!state.config.ask.configured) state.pane = "build";

    await Promise.all(state.files.map((slot) => inspect(slot)));
    let running = null;
    try {
      const data = await api("/api/runs");
      state.runs = data.runs || [];
      running = data.running;
      renderRuns();
    } catch (err) {
      showBanner(err.message);
    }
    if (running) {
      resetMonitor();
      state.start = { pending: true };
      go(3);
      attach(running);
    } else {
      go(saved.step === 2 && canOpen(2) ? 2 : 1);
    }
  }

  boot();
})();
