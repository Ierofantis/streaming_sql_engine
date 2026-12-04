(() => {
  "use strict";

  const $ = (id) => document.getElementById(id);
  const num = new Intl.NumberFormat("en-US");
  const compact = new Intl.NumberFormat("en-US", { notation: "compact", maximumFractionDigits: 1 });
  const MB = 1048576;
  const MAX_ROWS_SHOWN = 300;
  const MAX_POINTS = 800;
  const COLORS = { out: "#3fae7b", mem: "#9a80e6" };
  const LETTERS = "ABCDEFGHIJKL";
  const MAX_FILES = LETTERS.length;
  // One colour per file. The letter always accompanies it, so files past the
  // eighth reuse a colour without becoming ambiguous.
  const FILE_COLORS = ["#c98f2e", "#4f97d8", "#d477b4", "#3bb3c3", "#9fb542", "#b98a6a", "#7f8cf0", "#c3c7d1"];
  const MODE_LABELS = {
    matches: "Rows in both files",
    only_a: "Rows only in A",
    only_b: "Rows only in B",
    differ: "Values that differ",
  };

  function sideColor(side) {
    const index = LETTERS.indexOf(String(side).toUpperCase());
    return index < 0 ? COLORS[side] : FILE_COLORS[index % FILE_COLORS.length];
  }

  const state = {
    files: [],            // one slot per file; the first is file A
    pairsTouched: false,
    pairs: [],            // { a: column of A, file: index of the other file, b: its column }
    mode: "matches",      // matches, only (with target), differ
    target: 0,
    tab: 0,               // "result" or the index of a file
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

  function newSlot() {
    const slot = { info: null, token: 0, keyTouched: false, suggested: [] };
    slot.keySelect = el("select", "select grow");
    slot.keySelect.disabled = true;
    slot.keySelect.addEventListener("change", () => { slot.keyTouched = true; refresh(); });
    return slot;
  }

  function loaded() { return state.files.every((slot) => slot.info); }

  function renderSources() {
    const host = $("sources");
    host.replaceChildren();
    state.files.forEach((slot, index) => {
      const letter = LETTERS[index];
      const row = el("div", "source");
      const main = el("div", "source-main");
      const label = el("label", "label", `File ${letter}`);
      label.htmlFor = `path${letter}`;
      const line = el("div", "path-row");
      const input = el("input", "input mono");
      input.id = `path${letter}`;
      input.type = "text";
      input.spellcheck = false;
      input.autocomplete = "off";
      input.placeholder = index === 0 ? "C:\\data\\catalog.csv" : "C:\\data\\supplier_feed.csv";
      input.value = slot.path || "";
      input.addEventListener("change", () => inspect(slot));
      input.addEventListener("keydown", (e) => { if (e.key === "Enter") { e.preventDefault(); inspect(slot); } });
      const browse = el("button", "btn");
      browse.type = "button";
      browse.innerHTML = '<svg class="icon" aria-hidden="true"><use href="#i-folder"/></svg>Browse';
      browse.setAttribute("aria-label", `Browse for file ${letter}`);
      browse.addEventListener("click", () => pick(slot, browse));
      line.append(input, browse);
      if (state.files.length > 2) {
        const remove = el("button", "btn btn-quiet btn-icon");
        remove.type = "button";
        remove.setAttribute("aria-label", `Remove file ${letter}`);
        remove.title = `Remove file ${letter}`;
        remove.innerHTML = '<svg class="icon" aria-hidden="true"><use href="#i-x"/></svg>';
        remove.addEventListener("click", () => removeFile(slot));
        line.append(remove);
      }
      const meta = el("p", "meta", slot.metaText || "CSV, TSV, JSONL or Excel");
      if (slot.metaKind) meta.dataset.state = slot.metaKind;
      main.append(label, line, meta);
      row.append(badge(letter), main);
      host.append(row);
      slot.input = input;
      slot.meta = meta;
      slot.keySelect.setAttribute("aria-label", `Key column in file ${letter}`);
    });
    $("addFile").disabled = state.files.length >= MAX_FILES || state.running;
  }

  function setMeta(slot, text, kind) {
    slot.metaText = text;
    slot.metaKind = kind || "";
    if (!slot.meta) return;
    slot.meta.textContent = text;
    if (kind) slot.meta.dataset.state = kind; else delete slot.meta.dataset.state;
    slot.input.setAttribute("aria-invalid", kind === "error" ? "true" : "false");
  }

  function savePaths() {
    localStorage.setItem("fc.paths", JSON.stringify(state.files.map((slot) => (slot.info ? slot.info.path : ""))));
  }

  async function inspect(slot) {
    const path = slot.input.value.trim();
    slot.path = path;
    const token = ++slot.token;
    if (!path) {
      slot.info = null;
      setMeta(slot, "CSV, TSV, JSONL or Excel");
      filesChanged();
      return;
    }
    if (slot.info && slot.info.path === path) return;
    setMeta(slot, "Reading the file…");
    try {
      const info = await api("/api/inspect", { path });
      if (token !== slot.token) return;
      slot.info = info;
      slot.path = info.path;
      slot.input.value = info.path;
      const rows = info.rows_exact ? `${num.format(info.rows)} rows` : `about ${num.format(info.rows)} rows`;
      const kind = info.format === "excel" ? "Excel, converted to CSV" : info.format.toUpperCase();
      setMeta(slot, `${info.name} · ${kind} · ${fileSize(info.size)} · ${info.columns.length} columns · ${rows}`, "ok");
      savePaths();
    } catch (err) {
      if (token !== slot.token) return;
      slot.info = null;
      setMeta(slot, err.message, "error");
    }
    filesChanged();
  }

  async function pick(slot, button) {
    button.disabled = true;
    setMeta(slot, "Choose a file in the dialog that opened on this computer…");
    try {
      const picked = await api("/api/pick", {});
      if (picked.path) {
        slot.input.value = picked.path;
        slot.info = null;
        await inspect(slot);
      } else if (slot.info) {
        slot.info = null;
        await inspect(slot);
      } else {
        setMeta(slot, "CSV, TSV, JSONL or Excel");
      }
    } catch (err) {
      setMeta(slot, err.message, "error");
    }
    button.disabled = false;
  }

  function addFile() {
    if (state.files.length >= MAX_FILES) return;
    state.files.push(newSlot());
    renderSources();
    filesChanged();
    state.files[state.files.length - 1].input.focus();
  }

  function removeFile(slot) {
    const index = state.files.indexOf(slot);
    if (index < 0 || state.files.length <= 2) return;
    state.files.splice(index, 1);
    // Pairs and the chosen question point at files by position.
    state.pairs = state.pairs.filter((p) => p.file !== index)
      .map((p) => (p.file > index ? { ...p, file: p.file - 1 } : p));
    if (state.mode === "only") {
      if (state.target === index) { state.mode = "matches"; state.target = 0; }
      else if (state.target > index) state.target -= 1;
    }
    if (state.tab === index) state.tab = "result";
    else if (typeof state.tab === "number" && state.tab > index) state.tab -= 1;
    if (index === 0) for (const other of state.files) other.suggested = [];
    savePaths();
    renderSources();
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

  function renderKeys() {
    const host = $("keys");
    host.replaceChildren();
    host.className = state.files.length > 2 ? "key-list" : "key-row";
    state.files.forEach((slot, index) => {
      fillSelect(slot.keySelect, slot.info ? slot.info.columns : []);
      const equals = el("span", "equals", "=");
      equals.setAttribute("aria-hidden", "true");
      if (state.files.length > 2) {
        const row = el("div", "key-row");
        if (index === 0) equals.style.visibility = "hidden";
        row.append(equals, badge(LETTERS[index]), slot.keySelect);
        host.append(row);
      } else {
        if (index > 0) host.append(equals);
        host.append(badge(LETTERS[index]), slot.keySelect);
      }
    });
  }

  function renderModes() {
    const host = $("modeList");
    host.replaceChildren();
    const count = state.files.length;
    const options = [{ value: "matches", text: count === 2 ? "Rows in both files" : `Rows in all ${count} files` }];
    state.files.forEach((slot, index) => {
      options.push({ value: `only:${index}`, text: `Rows only in ${LETTERS[index]}` });
    });
    options.push({ value: "differ", text: "Matched rows whose values differ" });
    const current = state.mode === "only" ? `only:${state.target}` : state.mode;
    for (const option of options) {
      const label = el("label", "radio");
      const input = el("input");
      input.type = "radio";
      input.name = "mode";
      input.value = option.value;
      input.checked = option.value === current;
      label.append(input, el("span", "", option.text));
      host.append(label);
    }
    $("modeHint").hidden = count === 2;
  }

  function renderTabs() {
    const host = $("tabs");
    host.replaceChildren();
    const make = (key, nodes) => {
      const button = el("button", "tab");
      button.type = "button";
      button.setAttribute("role", "tab");
      button.setAttribute("aria-controls", "tablePanel");
      button.setAttribute("aria-selected", String(state.tab === key));
      button.append(...nodes);
      button.addEventListener("click", () => selectTab(key));
      host.append(button);
    };
    make("result", [document.createTextNode("Result")]);
    state.files.forEach((slot, index) => {
      make(index, [badge(LETTERS[index]), document.createTextNode(`File ${LETTERS[index]}`)]);
    });
  }

  let changeToken = 0;

  async function filesChanged() {
    const token = ++changeToken;
    renderKeys();
    renderModes();
    renderTabs();
    const first = state.files[0];
    const count = state.files.length;
    $("keyHint").textContent = loaded()
      ? `Rows match when these ${count === 2 ? "two" : count} columns hold the same value, compared as text.`
      : `Pick ${count === 2 ? "both" : "all"} files to choose the key columns.`;

    if (first.info) {
      // Each other file is matched against file A.
      await Promise.all(state.files.slice(1).map(async (slot, offset) => {
        if (!slot.info) return;
        try {
          const suggestion = await api("/api/suggest", { a: first.info.path, b: slot.info.path });
          if (token !== changeToken) return;
          slot.suggested = suggestion.pairs || [];
          if (suggestion.key) {
            if (offset === 0 && !first.keyTouched) first.keySelect.value = suggestion.key.a;
            if (!slot.keyTouched) slot.keySelect.value = suggestion.key.b;
            if (loaded()) {
              $("keyHint").textContent =
                "Suggested from the column names and sample values. Change it if it is wrong.";
            }
          }
        } catch (err) {
          slot.suggested = [];
        }
      }));
      if (token !== changeToken) return;
      if (!state.pairsTouched) state.pairs = defaultPairs();
    }
    state.pairs = state.pairs.filter((p) => {
      const other = state.files[p.file];
      return first.info && other && other.info && first.info.columns.includes(p.a) && other.info.columns.includes(p.b);
    });
    renderPairs();
    renderTable();
    refresh();
  }

  function defaultPairs() {
    const pairs = [];
    state.files.forEach((slot, index) => {
      if (index === 0 || !slot.info) return;
      const numeric = slot.suggested.filter((p) => /price|cost|amount|qty|quantity|stock/i.test(`${p.a} ${p.b}`));
      const best = (numeric.length ? numeric : slot.suggested)[0];
      if (best) pairs.push({ a: best.a, file: index, b: best.b });
    });
    return pairs;
  }

  // --------------------------------------------------------------- pairs

  function renderPairs() {
    const host = $("pairs");
    host.replaceChildren();
    const first = state.files[0];
    if (!loaded()) return;
    state.pairs.forEach((pair, index) => {
      const row = el("div", "pair");
      const selectA = el("select", "select grow");
      const selectB = el("select", "select grow");
      selectA.setAttribute("aria-label", `Column of file A in pair ${index + 1}`);
      selectB.setAttribute("aria-label", `Column of file ${LETTERS[pair.file]} in pair ${index + 1}`);
      fillSelect(selectA, first.info.columns, pair.a);
      fillSelect(selectB, state.files[pair.file].info.columns, pair.b);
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
      let other = badge(LETTERS[pair.file]);
      if (state.files.length > 2) {
        // Which file the column of file A is compared with
        other = el("select", "select pair-file");
        other.setAttribute("aria-label", `File compared with A in pair ${index + 1}`);
        state.files.forEach((slot, position) => {
          if (position === 0) return;
          const option = el("option", "", LETTERS[position]);
          option.value = String(position);
          other.append(option);
        });
        other.value = String(pair.file);
        other.style.borderColor = sideColor(LETTERS[pair.file]);
        other.addEventListener("change", () => {
          pair.file = Number(other.value);
          const columns = state.files[pair.file].info.columns;
          const match = state.files[pair.file].suggested.find((p) => p.a === pair.a);
          pair.b = match ? match.b : columns.includes(pair.b) ? pair.b : columns[0];
          state.pairsTouched = true;
          renderPairs();
          refresh();
        });
      }
      row.append(badge("A"), selectA, other, selectB, remove);
      host.append(row);
    });
  }

  function addPair() {
    if (!loaded()) return;
    const first = state.files[0];
    const used = new Set(state.pairs.map((p) => `${p.file}:${p.a}`));
    let pair = null;
    state.files.forEach((slot, index) => {
      if (pair || index === 0) return;
      const suggestion = slot.suggested.find((p) => !used.has(`${index}:${p.a}`));
      if (suggestion) pair = { a: suggestion.a, file: index, b: suggestion.b };
    });
    if (!pair) {
      const other = state.files[1];
      pair = {
        a: first.info.columns.find((c) => c !== first.keySelect.value) || first.info.columns[0],
        file: 1,
        b: other.info.columns.find((c) => c !== other.keySelect.value) || other.info.columns[0],
      };
    }
    state.pairs.push(pair);
    state.pairsTouched = true;
    renderPairs();
    refresh();
  }

  // ----------------------------------------------------------- readiness

  function spec() {
    return {
      files: state.files.map((slot) => ({ path: slot.info.path, key: slot.keySelect.value })),
      mode: state.mode,
      target: state.target,
      strategy: $("strategy").value,
      pairs: state.mode === "differ" ? state.pairs : [],
    };
  }

  function problem() {
    const missing = state.files.findIndex((slot) => !slot.info);
    if (state.files.every((slot) => !slot.info)) return "Choose the files to compare";
    if (missing >= 0) {
      return missing < 2 ? `Choose file ${LETTERS[missing]}` : `Choose file ${LETTERS[missing]}, or remove it`;
    }
    if (state.files.some((slot) => !slot.keySelect.value)) return "Choose the key columns";
    if (state.files.length > 2 && $("strategy").value === "duckdb") {
      return "DuckDB is set up for two files. Choose another join strategy";
    }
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
      box.textContent = loaded() ? `${problem()}.` : "Pick the files to see the query.";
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
    $("addFile").disabled = running || state.files.length >= MAX_FILES;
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
    else if (event.type === "step") onStep(event);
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

    renderLegend();
    setStep(event);
    renderTable();
  }

  // A comparison of more than two files runs as one join per extra file.
  function onStep(event) {
    const start = state.start;
    if (!start) return;
    Object.assign(start, {
      step: event.step, steps: event.steps, probe: event.probe, build: event.build,
      probe_name: event.probe_name, strategy: event.strategy, strategy_label: event.strategy_label,
    });
    state.lastTick = null;
    state.samples = [{ t: event.elapsed, total: 0 }];
    const marker = { t: event.elapsed, label: `step ${event.step}` };
    rateChart.markers.push(marker);
    memChart.markers.push(marker);
    for (const id of ["laneBuild", "laneProbe", "laneOut"]) setLane(id, 0, "–", false);
    setStep(start);
  }

  function setStep(start) {
    const verb = { index: "Index", memory: "Load", merge: "Stream" }[start.strategy];
    const probeName = start.probe_name || `file ${start.probe}`;
    start.probe_name = probeName;
    setLaneHead("laneBuild", start.build, `${verb} file ${start.build}`);
    setLaneHead("laneProbe", start.probe, `Stream ${probeName.replace(/^the /, "")}`);
    const midway = start.steps > 1 && start.step < start.steps;
    $("laneOut").querySelector(".lane-title").textContent =
      midway ? "Rows kept so far" : start.mode_label || MODE_LABELS[start.mode];
    const steps = start.steps > 1 ? ` · step ${start.step} of ${start.steps}` : "";
    $("flowNote").textContent = `${start.strategy_label}${steps}`;
  }

  function renderLegend() {
    const host = $("rateLegend");
    host.replaceChildren();
    state.files.forEach((slot, index) => {
      const item = el("li");
      const key = el("span", "key");
      key.style.background = sideColor(LETTERS[index]);
      item.append(key, document.createTextNode(`reading ${LETTERS[index]}`));
      host.append(item);
    });
  }

  function setLaneHead(id, side, title) {
    const lane = $(id);
    const mark = lane.querySelector(".side-badge");
    mark.style.background = sideColor(side);
    mark.textContent = side;
    lane.querySelector(".lane-title").textContent = title;
    lane.querySelector(".fill").style.background = sideColor(side);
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
      if (previous && previous.phase === "indexing" && !indexing && start.strategy !== "merge" && !(start.steps > 1)) {
        const marker = { t: tick.elapsed, label: "join starts" };
        rateChart.markers.push(marker);
        memChart.markers.push(marker);
      }
      rateChart.draw();
      memChart.draw();
    }

    // Stat panels
    $("statOut").textContent = num.format(tick.out);
    $("statOutSub").textContent = outCaption(start, tick);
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
    const filtered = start.mode === "differ" && !(start.step < start.steps);
    const share = filtered ? pct(tick.out, tick.joined) : pct(tick.out, tick.probe_rows);
    const basis = filtered ? "matched rows" : start.probe_name;
    // The bar grows under the streamed file and stops at the final share.
    setLane("laneOut", share * probePct / 100, `${num.format(tick.out)} rows · ${share.toFixed(1)}% of ${basis}`, !indexing);

    // Status line
    if (!done) {
      const phasePct = indexing ? buildPct : probePct;
      const stepText = start.steps > 1 ? `Step ${start.step} of ${start.steps} · ` : "";
      const phaseText = stepText + (indexing
        ? `${start.strategy === "memory" ? "Loading" : "Indexing"} file ${start.build}`
        : `Joining, streaming ${start.probe_name}`);
      setStatus(`${phaseText} · ${phasePct.toFixed(0)}%`, "running");
      $("statTimeSub").textContent = `${phaseText} · ${phasePct.toFixed(0)}%`;
    }

    if (tick.rows && tick.rows.length) appendRows(tick.rows);
    state.result.total = tick.out;
    updateTableNote();
  }

  function outCaption(start, tick) {
    const mode = start.mode;
    if (start.steps > 1) {
      // Counts before the last step are of the result so far.
      if (start.step < start.steps) return `After step ${start.step} of ${start.steps}`;
      if (mode === "matches") return `Rows found in all ${start.steps + 1} files`;
      if (mode === "only") return `Rows of ${start.probe} with no match in the other files`;
      return `Of ${num.format(tick.joined)} matched rows`;
    }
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
    renderTabs();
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
        ? "No result yet. Choose the files and press Run."
        : state.running ? "Waiting for the first rows…"
        : "No rows. Nothing in these files answers this question.";
    } else {
      const slot = state.files[state.tab];
      const file = slot ? slot.info : null;
      if (file) {
        for (const column of file.columns) headRow.append(headerCell("", column));
        head.append(headRow);
        const fragment = document.createDocumentFragment();
        for (const row of file.sample) fragment.append(bodyRow(row));
        body.append(fragment);
      }
      empty.hidden = Boolean(file);
      empty.textContent = `Pick file ${LETTERS[state.tab] || ""} to preview its first rows.`;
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
      const slot = state.files[state.tab];
      const file = slot ? slot.info : null;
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
      tr.append(el("td", "", run.mode_label || MODE_LABELS[run.mode] || run.mode));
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

  $("addFile").addEventListener("click", addFile);

  $("demoBtn").addEventListener("click", async () => {
    const button = $("demoBtn");
    const rows = Number($("demoRows").value);
    button.disabled = true;
    button.textContent = "Generating…";
    try {
      const demo = await api("/api/demo", { rows, sorted: $("demoSorted").checked });
      const [first, second] = state.files;
      first.input.value = demo.a;
      second.input.value = demo.b;
      first.info = second.info = null;
      first.keyTouched = second.keyTouched = false;
      state.pairsTouched = false;
      $("demoNote").textContent = demo.note;
      $("demoNote").hidden = false;
      await Promise.all([inspect(first), inspect(second)]);
    } catch (err) {
      showBanner(err.message);
    }
    button.textContent = "Generate";
    button.disabled = state.running;
  });

  $("strategy").addEventListener("change", refresh);
  $("addPair").addEventListener("click", addPair);
  $("runBtn").addEventListener("click", run);
  $("bannerClose").addEventListener("click", () => { $("banner").hidden = true; });

  $("modeList").addEventListener("change", (event) => {
    const value = event.target.value;
    if (value.startsWith("only:")) {
      state.mode = "only";
      state.target = Number(value.slice(5));
    } else {
      state.mode = value;
    }
    if (state.mode === "differ" && !state.pairs.length && loaded()) {
      state.pairs = defaultPairs();
      if (!state.pairs.length) addPair();
      renderPairs();
    }
    refresh();
  });

  document.addEventListener("keydown", (event) => {
    if ((event.ctrlKey || event.metaKey) && event.key === "Enter") {
      event.preventDefault();
      if (!state.running) run();
    }
  });

  async function boot() {
    let saved = [];
    try {
      saved = JSON.parse(localStorage.getItem("fc.paths") || "[]");
    } catch (err) {
      saved = [];
    }
    if (!saved.length) saved = [localStorage.getItem("fc.path.a") || "", localStorage.getItem("fc.path.b") || ""];
    saved = saved.filter((path, index) => index < 2 || path).slice(0, MAX_FILES);
    while (saved.length < 2) saved.push("");
    state.files = saved.map((path) => Object.assign(newSlot(), { path }));
    renderSources();
    renderKeys();
    renderModes();
    renderTabs();
    renderTable();
    renderRuns();
    refresh();
    await Promise.all(state.files.map((slot) => inspect(slot)));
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
