(() => {
  "use strict";

  // The SQL page: files as tables, a query written by hand or from plain
  // language, run through the library's Engine. The helpers and the chart
  // are the same as on the File compare page (app.js).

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

  const TABLE_MODES = [
    ["file", "File table · Rust hash join",
      "register_file(name, path). Rust reads it directly and joins with a hash index on every core. With the Rust path off it is joined with the lookup join. Every value is text and an empty cell is NULL."],
    ["memory", "Lookup join · plain source",
      "register(name, source): a Python generator. When it is the joined table, all its rows go into a dictionary keyed by the join column (lookup join): fast per row, memory grows with the file."],
    ["sorted", "Merge join · file sorted by",
      "register_file(name, path, ordered_by=column): tells the engine the file is sorted by that column. When the first table of the query and a joined table are both sorted by their join columns, the engine walks them side by side (merge join): nothing is indexed and memory stays flat. In Rust with the Rust path on, in Python with it off. The app checks the first 5,000 rows."],
    ["index", "MMAP join · file index on disk",
      "register(name, source, filename=path): gives the engine the file itself. When it is the joined table, the file is memory-mapped: only key hashes and byte offsets stay in memory and matching rows are read from disk (MMAP join): low memory, more work per match."],
  ];

  const SAMPLE_SQL = [
    "SELECT c.ean, c.name, c.price, f.supplier_price, f.supplier",
    "FROM catalog c",
    "JOIN feed f ON c.ean = f.barcode",
    "WHERE c.price != f.supplier_price",
  ].join("\n");

  const state = {
    tables: [],           // one slot per file
    tab: "result",        // "result" or the index of a table
    config: { native: false, ask: { configured: false, model: "" } },
    check: null,          // the server's verdict on the SQL in the editor
    log: [],              // what the engine printed in debug mode
    asking: false,
    running: false,
    job: null,
    stream: null,
    start: null,
    lastTick: null,
    previous: null,       // the tick before the last one, for the rate
    result: { columns: [], rows: [], total: 0 },
    runs: [],
  };

  // -------------------------------------------------------------- tables

  function newSlot(path, name) {
    return { path: path || "", name: name || "", nameTouched: Boolean(name), info: null, token: 0, mode: "file", sortedBy: "" };
  }

  function loadedTables() {
    return state.tables.filter((slot) => slot.info && slot.name.trim());
  }

  function tableName(path, taken) {
    let base = path.split(/[\\/]/).pop().replace(/\.[^.]+$/, "").toLowerCase().replace(/[^a-z0-9_]+/g, "_").replace(/^_+|_+$/g, "");
    base = base.replace(/_?\d{4,}$/, "") || "t";      // drop a trailing row count or date
    if (/^\d/.test(base)) base = `t_${base}`;
    let name = base;
    for (let n = 2; taken.has(name); n++) name = `${base}_${n}`;
    return name;
  }

  function renderTables() {
    const host = $("tables");
    host.replaceChildren();
    state.tables.forEach((slot, index) => {
      const box = el("div", "table-slot");
      const row = el("div", "path-row");

      const name = el("input", "input mono table-name");
      name.value = slot.name;
      name.placeholder = "name";
      name.spellcheck = false;
      name.setAttribute("aria-label", `Name of table ${index + 1}`);
      name.addEventListener("input", () => {
        slot.name = name.value;
        slot.nameTouched = true;
        renderChips(slot);
        renderTabs();
        changed();
      });

      const input = el("input", "input mono grow");
      input.value = slot.path;
      input.placeholder = "Path to a CSV, TSV, JSONL or Excel file";
      input.spellcheck = false;
      input.setAttribute("aria-label", `File of table ${index + 1}`);
      input.addEventListener("change", () => { slot.path = input.value; inspect(slot); });
      input.addEventListener("keydown", (event) => { if (event.key === "Enter") input.blur(); });

      const browse = el("button", "btn btn-icon");
      browse.type = "button";
      browse.setAttribute("aria-label", `Browse for the file of table ${index + 1}`);
      browse.title = "Browse";
      browse.innerHTML = '<svg class="icon" aria-hidden="true"><use href="#i-folder"/></svg>';
      browse.addEventListener("click", () => pick(slot, browse));

      row.append(name, input, browse);
      if (state.tables.length > 1) {
        const remove = el("button", "btn btn-quiet btn-icon");
        remove.type = "button";
        remove.setAttribute("aria-label", `Remove table ${index + 1}`);
        remove.title = "Remove";
        remove.innerHTML = '<svg class="icon" aria-hidden="true"><use href="#i-x"/></svg>';
        remove.addEventListener("click", () => {
          state.tables.splice(index, 1);
          if (state.tab !== "result") state.tab = "result";
          renderTables();
          renderTabs();
          renderTable();
          changed();
        });
        row.append(remove);
      }

      const modeRow = el("div", "path-row mode-row");
      const modeLabel = el("span", "label", "Read as");
      const mode = el("select", "select grow");
      mode.setAttribute("aria-label", `How table ${index + 1} is registered with the engine`);
      for (const [value, label] of TABLE_MODES) {
        const option = el("option", "", label);
        option.value = value;
        mode.append(option);
      }
      mode.addEventListener("change", () => { slot.mode = mode.value; renderMode(slot); changed(); });
      const sorted = el("select", "select");
      sorted.setAttribute("aria-label", `Column table ${index + 1} is sorted by`);
      sorted.addEventListener("change", () => { slot.sortedBy = sorted.value; changed(); });
      modeRow.append(modeLabel, mode, sorted);

      const sortRow = el("div", "sort-row");
      const sortButton = el("button", "btn", "Sort a copy by this column");
      sortButton.type = "button";
      sortButton.addEventListener("click", () => sortCopy(slot, sortButton));
      sortRow.append(sortButton, el("span", "meta", "Not sorted yet? Rust writes a sorted copy and the table reads that."));
      slot.sortRow = sortRow;

      slot.nameInput = name;
      slot.input = input;
      slot.modeSelect = mode;
      slot.sortedSelect = sorted;
      slot.modeNote = el("p", "meta");
      slot.meta = el("p", "meta");
      slot.chips = el("div", "chips");
      box.append(row, slot.meta, slot.chips, modeRow, slot.modeNote, sortRow);
      host.append(box);
      describe(slot);
      renderChips(slot);
    });
    $("addTable").hidden = state.tables.length >= 12;
  }

  function describe(slot, error) {
    if (error) {
      slot.meta.textContent = error;
      slot.meta.dataset.state = "error";
      slot.input.setAttribute("aria-invalid", "true");
      return;
    }
    slot.input.removeAttribute("aria-invalid");
    const info = slot.info;
    if (!info) {
      slot.meta.textContent = slot.path ? "Reading the file…" : "Paste a path or browse.";
      slot.meta.dataset.state = "";
      return;
    }
    const rows = info.rows_exact ? num.format(info.rows) : `about ${num.format(info.rows)}`;
    const kind = { csv: "CSV", jsonl: "JSONL", excel: "Excel, first sheet" }[info.format] || info.format;
    slot.meta.textContent = `${kind} · ${fileSize(info.size)} · ${rows} rows · ${info.columns.length} columns`;
    slot.meta.dataset.state = "ok";
    // Show the file name, which is at the end of a long path.
    if (document.activeElement !== slot.input) slot.input.scrollLeft = slot.input.scrollWidth;
  }

  function renderMode(slot) {
    const jsonl = Boolean(slot.info && slot.info.format === "jsonl");
    if (jsonl && slot.mode === "file") slot.mode = "memory";   // JSONL cannot be a file table
    slot.modeSelect.options[0].disabled = jsonl;
    slot.modeSelect.value = slot.mode;
    const columns = slot.info ? slot.info.columns : [];
    slot.sortedSelect.replaceChildren();
    for (const column of columns) {
      const option = el("option", "", column);
      option.value = column;
      slot.sortedSelect.append(option);
    }
    if (!columns.includes(slot.sortedBy)) slot.sortedBy = columns[0] || "";
    slot.sortedSelect.value = slot.sortedBy;
    slot.sortedSelect.hidden = slot.mode !== "sorted";
    slot.sortRow.hidden = slot.mode !== "sorted" || !slot.info || jsonl;
    slot.modeNote.textContent = TABLE_MODES.find(([value]) => value === slot.mode)[2];
  }

  function renderChips(slot) {
    renderMode(slot);
    slot.chips.replaceChildren();
    if (!slot.info) return;
    for (const column of slot.info.columns) {
      const chip = el("button", "chip mono", column);
      chip.type = "button";
      chip.title = `Insert ${slot.name || "table"}.${column} into the query`;
      chip.addEventListener("click", () => insertIntoSql(`${slot.name.trim() || "t"}.${/^[A-Za-z_][A-Za-z0-9_]*$/.test(column) ? column : "`" + column + "`"}`));
      slot.chips.append(chip);
    }
  }

  function insertIntoSql(text) {
    const box = $("sql");
    const from = box.selectionStart ?? box.value.length;
    const to = box.selectionEnd ?? box.value.length;
    box.value = box.value.slice(0, from) + text + box.value.slice(to);
    box.focus();
    box.setSelectionRange(from + text.length, from + text.length);
    changed();
  }

  async function inspect(slot) {
    const token = ++slot.token;
    slot.info = null;
    const path = slot.path.trim();
    describe(slot);
    renderChips(slot);
    if (!path) { changed(); renderTabs(); renderTable(); return; }
    try {
      const info = await api("/api/inspect", { path });
      if (token !== slot.token) return;
      slot.info = info;
      if (!slot.nameTouched || !slot.name.trim()) {
        const taken = new Set(state.tables.filter((other) => other !== slot).map((other) => other.name.trim()));
        slot.name = tableName(info.path, taken);
        slot.nameInput.value = slot.name;
      }
      describe(slot);
    } catch (err) {
      if (token !== slot.token) return;
      describe(slot, err.message);
    }
    renderChips(slot);
    renderTabs();
    renderTable();
    changed();
  }

  // Merge join needs sorted files: write a sorted copy with the library's sort_file.
  async function sortCopy(slot, button) {
    if (!slot.info) return;
    const column = slot.sortedBy;
    button.disabled = true;
    button.textContent = "Sorting…";
    try {
      const done = await api("/api/sort", { path: slot.info.path, column });
      slot.nameTouched = true;          // keep the table's name: the SQL uses it
      slot.path = done.path;
      slot.input.value = done.path;
      slot.sortedBy = column;
      await inspect(slot);
      slot.meta.textContent += ` · sorted by ${column} in ${done.seconds} s (${done.engine === "rust" ? "Rust" : "Python"})`;
    } catch (err) {
      showBanner(err.message);
    }
    button.textContent = "Sort a copy by this column";
    button.disabled = false;
  }

  async function pick(slot, button) {
    button.disabled = true;
    try {
      const picked = await api("/api/pick", {});
      if (picked.path) {
        slot.path = picked.path;
        slot.input.value = picked.path;
        await inspect(slot);
      }
    } catch (err) {
      showBanner(err.message);
    }
    button.disabled = false;
  }

  // ------------------------------------------------------- check and ask

  function body(extra) {
    return Object.assign({
      tables: loadedTables().map((slot) => ({
        name: slot.name.trim(), path: slot.info.path, mode: slot.mode, sorted_by: slot.sortedBy,
      })),
      sql: $("sql").value,
      options: options(),
    }, extra);
  }

  const PRESETS = {
    rust: { mode: "file", native: true, polars: false,
      note: "Every table is a file table and the Rust path is on. Rust reads the files on every core and joins with hash indexes. The fastest way; CSV, TSV and Excel only." },
    lookup: { mode: "memory", polars: false,
      note: "Every table is a plain Python source. The joined table is loaded into a dictionary keyed by the join column. The engine's default join: simple and fast per row, memory grows with the joined table." },
    merge: { mode: "sorted", polars: false,
      note: "Every table is declared sorted. The first table of the query and a joined table, both sorted by their join columns, are walked side by side: nothing is indexed and memory stays flat. With the Rust path on, Rust does it on every core; with it off, the Python merge join does. Choose the sorted column of each table under Tables; \"Sort a copy by this column\" sorts a file that is not." },
    mmap: { mode: "index", polars: false,
      note: "Every table is given as a file to index. The joined table is memory-mapped: only key hashes and byte offsets stay in memory and matching rows are read from disk. For files larger than memory." },
    polars: { mode: "memory", polars: true,
      note: "Polars is on. The joined table becomes a Polars DataFrame and rows are joined in batches of 10,000. A joined table under 10,000 rows still uses the lookup join." },
    custom: { note: "The tables are read in different ways. Each join uses what its two tables allow; \"How it runs\" names the join picked for each." },
  };

  function currentPreset() {
    if ($("optPolars").checked && !$("optPolars").disabled) return "polars";
    const modes = new Set(state.tables.filter((slot) => slot.info || slot.path).map((slot) => slot.mode));
    if (modes.size > 1) return "custom";
    const mode = modes.size ? [...modes][0] : "file";
    if (mode === "file") return $("optNative").checked ? "rust" : "lookup";
    return { memory: "lookup", sorted: "merge", index: "mmap" }[mode];
  }

  function syncPreset() {
    const preset = currentPreset();
    $("joinPreset").value = preset;
    $("joinPreset").options[$("joinPreset").options.length - 1].hidden = preset !== "custom";
    $("joinPresetNote").textContent = PRESETS[preset].note;
  }

  function applyPreset(name) {
    const preset = PRESETS[name];
    if (!preset.mode) return;
    for (const slot of state.tables) {
      slot.mode = preset.mode;
      if (slot.modeSelect) renderMode(slot);
    }
    if (!$("optPolars").disabled) $("optPolars").checked = preset.polars;
    if (name === "rust" && !$("optNative").disabled) $("optNative").checked = true;
    changed();
  }

  function options() {
    return {
      native: $("optNative").checked,
      threads: Math.max(0, Math.round(Number($("optThreads").value) || 0)),
      polars: $("optPolars").checked && !$("optPolars").disabled,
      first_match_only: $("optFirst").checked,
      debug: $("optDebug").checked,
    };
  }

  function save() {
    localStorage.setItem("fc.sql", JSON.stringify({
      tables: state.tables.map((slot) => ({
        path: slot.path, name: slot.nameTouched ? slot.name : "", mode: slot.mode, sortedBy: slot.sortedBy,
      })),
      sql: $("sql").value,
      question: $("question").value,
      options: options(),
    }));
  }

  let checkTimer = 0;
  let checkToken = 0;

  function changed() {
    save();
    state.check = null;
    $("optThreads").disabled = !$("optNative").checked || $("optPolars").checked;
    renderStarters();
    syncPreset();
    refresh();
    clearTimeout(checkTimer);
    checkTimer = setTimeout(check, 350);
  }

  function setNote(text, kind) {
    const note = $("sqlNote");
    note.textContent = text;
    note.dataset.state = kind || "";
  }

  async function check() {
    const token = ++checkToken;
    if (!loadedTables().length) { setNote("Add a table first.", ""); return; }
    if (!$("sql").value.trim()) { setNote("The engine reads SELECT, JOIN, LEFT JOIN and WHERE.", ""); return; }
    try {
      const verdict = await api("/api/query/check", body());
      if (token !== checkToken) return;
      state.check = verdict;
      if (verdict.ok) {
        const columns = verdict.columns.length;
        setNote(`Ready. Runs in: ${verdict.how_label} · ${columns} ${columns === 1 ? "column" : "columns"} out`, "ok");
      } else {
        setNote(verdict.error, "error");
      }
    } catch (err) {
      if (token !== checkToken) return;
      setNote(err.message, "error");
    }
    refresh();
    if (state.tab === "plan" || state.tab === "code") renderTable();
  }

  // Ready-made comparisons of the first two tables, as plain SQL to edit.
  function renderStarters() {
    const [a, b] = loadedTables();
    $("starters").hidden = !(a && b);
    const row = $("starterRow");
    row.replaceChildren();
    if (!(a && b)) return;
    const id = (column) => (/^[A-Za-z_][A-Za-z0-9_]*$/.test(column) ? column : "`" + column + "`");
    const A = a.name.trim();
    const B = b.name.trim();
    const shared = a.info.columns.find((column) => b.info.columns.includes(column));
    const keyA = shared || a.info.columns[0];
    const keyB = shared || b.info.columns[0];
    const list = (name, columns) => columns.slice(0, 4).map((column) => `${name}.${id(column)}`);
    const extra = b.info.columns.filter((column) => column !== keyB).slice(0, 2)
      .map((column) => `${B}.${id(column)}` + (a.info.columns.slice(0, 4).includes(column) ? ` AS ${id(B + "_" + column)}` : ""));
    const on = `ON ${A}.${id(keyA)} = ${B}.${id(keyB)}`;
    const starters = [
      ["Rows in both", `SELECT ${list(A, a.info.columns).concat(extra).join(", ")}\nFROM ${A}\nJOIN ${B} ${on}`],
      [`Only in ${A}`, `SELECT ${list(A, a.info.columns).join(", ")}\nFROM ${A}\nLEFT JOIN ${B} ${on}\nWHERE ${B}.${id(keyB)} IS NULL`],
      [`Only in ${B}`, `SELECT ${list(B, b.info.columns).join(", ")}\nFROM ${B}\nLEFT JOIN ${A} ON ${B}.${id(keyB)} = ${A}.${id(keyA)}\nWHERE ${A}.${id(keyA)} IS NULL`],
    ];
    const common = a.info.columns.find((column) => column !== keyA && column !== keyB && b.info.columns.includes(column));
    if (common) {
      starters.push([`Different ${common}`,
        `SELECT ${A}.${id(keyA)}, ${A}.${id(common)}, ${B}.${id(common)} AS ${id(B + "_" + common)}\nFROM ${A}\nJOIN ${B} ${on}\nWHERE ${A}.${id(common)} != ${B}.${id(common)}`]);
    }
    for (const [label, sql] of starters) {
      const button = el("button", "chip", label);
      button.type = "button";
      button.title = sql;
      button.addEventListener("click", () => { $("sql").value = sql; changed(); });
      row.append(button);
    }
  }

  function refresh() {
    const ready = Boolean(state.check && state.check.ok);
    $("runBtn").disabled = state.running ? false : !ready;
    $("askBtn").disabled = state.asking || !state.config.ask.configured || !loadedTables().length || !$("question").value.trim();
    if (!state.running && !state.lastTick) {
      setStatus(!loadedTables().length ? "Add a table to start"
        : ready ? "Ready to run" : "Write a query, or ask for one in plain language", "idle");
    }
  }

  async function ask() {
    if ($("askBtn").disabled) return;
    state.asking = true;
    $("askLabel").textContent = "Writing…";
    refresh();
    try {
      const answer = await api("/api/query/ask", body({ question: $("question").value }));
      $("sql").value = answer.sql;
      save();
      clearTimeout(checkTimer);
      ++checkToken;
      if (answer.check) {
        state.check = Object.assign({ ok: true }, answer.check);
        const columns = answer.check.columns.length;
        setNote(`Written by ${answer.model}. Runs in: ${answer.check.how_label} · ${columns} ${columns === 1 ? "column" : "columns"} out`, "ok");
      } else {
        state.check = { ok: false };
        setNote(`${answer.model} could not write a query the engine accepts. Last problem: ${answer.problem}`, "error");
      }
    } catch (err) {
      showBanner(err.message);
    }
    state.asking = false;
    $("askLabel").textContent = "Write the SQL";
    refresh();
  }

  function setStatus(text, kind) {
    const status = $("runStatus");
    status.textContent = text;
    status.dataset.state = kind || "idle";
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
    $("runIcon").setAttribute("href", running ? "#i-stop" : "#i-play");
    $("runLabel").textContent = running ? "Stop" : "Run";
    refresh();
  }

  function resetMonitor() {
    state.start = null;
    state.lastTick = null;
    state.previous = null;
    state.result = { columns: [], rows: [], total: 0 };
    state.log = [];
    rateChart.reset();
    memChart.reset();
    for (const id of ["statOut", "statRate", "statMem", "statTime"]) $(id).textContent = "–";
    $("statTimeUnit").textContent = "s";
    $("statOutSub").textContent = "Starting…";
    $("statRateSub").textContent = "Rows returned per second";
    $("statMemSub").textContent = "Private memory of the run's process";
    $("statTimeSub").textContent = "Starting";
    $("downloadBtn").hidden = true;
    $("banner").hidden = true;
  }

  async function run() {
    if (state.running) {
      if (state.job) api(`/api/jobs/${state.job}/cancel`, {}).catch((err) => showBanner(err.message));
      return;
    }
    if (!(state.check && state.check.ok)) return;
    resetMonitor();
    setRunning(true);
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
        setStatus("Lost the connection to the app server", "error");
        showBanner("The connection to the app server was lost. Check that it is still running in your terminal.");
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
    if (event.kind !== "sql") {
      // A comparison started on the other page is running.
      if (state.stream) state.stream.close();
      state.stream = null;
      state.running = false;
      setRunning(false);
      setStatus("A file comparison is running on the File compare page", "idle");
      return;
    }
    state.start = event;
    state.result = { columns: event.columns, rows: [], total: 0 };
    state.tab = "result";
    renderTabs();
    renderTable();
  }

  function onTick(tick) {
    if (!state.start) return;
    const before = state.lastTick;
    state.previous = before;
    state.lastTick = tick;

    $("statOut").textContent = num.format(tick.out);
    $("statOutSub").textContent = tick.how_label ? `Ran in: ${tick.how_label}` : "Preparing";
    const time = duration(tick.elapsed);
    $("statTime").textContent = time.value;
    $("statTimeUnit").textContent = time.unit;
    $("statMem").textContent = num.format(Math.round(tick.rss / MB));

    if (tick.phase === "preparing") {
      $("statTimeSub").textContent = "Reading files, indexing joins";
      setStatus("Preparing: reading the files and indexing the joined tables", "running");
    } else if (tick.phase === "returning") {
      $("statTimeSub").textContent = "Returning rows";
      setStatus(`Returning rows · ${tick.how_label} · ${num.format(tick.out)} so far`, "running");
    }

    if (before && tick.elapsed > before.elapsed) {
      const rate = (tick.out - before.out) / (tick.elapsed - before.elapsed);
      if (tick.phase !== "done") {
        $("statRate").textContent = num.format(Math.round(rate));
        rateChart.push({ t: tick.elapsed, v: Math.max(0, rate), c: "out" });
      }
    }
    memChart.push({ t: tick.elapsed, v: tick.rss / MB, c: "mem" });
    if (!memChart.hline && state.start.baseline) {
      memChart.hline = { v: state.start.baseline / MB, label: "before the query" };
    }
    rateChart.draw();
    memChart.draw();

    state.result.total = tick.out;
    if (tick.log && tick.log.length) {
      state.log.push(...tick.log);
      if (state.tab === "log") renderTable();
    }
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
        // Over before a second reading: show the average as the one point.
        rateChart.push({ t: elapsed, v: average, c: "out" });
        rateChart.draw();
      }
      $("statMem").textContent = num.format(Math.round((summary ? summary.peak : tick.peak) / MB));
      $("statMemSub").textContent = `Peak of the run · ${Math.round(state.start.baseline / MB)} MB before the query`;
    }

    if (outcome === "done") {
      setStatus(`Done in ${durationText(tick.elapsed)} · ${num.format(tick.out)} rows · ${tick.how_label}`, "done");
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

  // -------------------------------------------------------------- tables

  function renderTabs() {
    const host = $("tabs");
    host.replaceChildren();
    const add = (key, label) => {
      const tab = el("button", "tab", label);
      tab.type = "button";
      tab.setAttribute("role", "tab");
      tab.setAttribute("aria-selected", String(state.tab === key));
      tab.addEventListener("click", () => { state.tab = key; renderTabs(); renderTable(); });
      host.append(tab);
    };
    add("result", "Result");
    add("plan", "How it runs");
    add("code", "Python code");
    add("log", "Engine log");
    state.tables.forEach((slot, index) => { if (slot.info) add(index, slot.name.trim() || `table ${index + 1}`); });
  }

  function bodyRow(values) {
    const tr = el("tr");
    for (const value of values) {
      const td = el("td", "", value === null || value === undefined ? "NULL" : String(value));
      if (value === null || value === undefined) td.className = "null";
      tr.append(td);
    }
    return tr;
  }

  function renderTable() {
    const head = $("grid").tHead;
    const rows = $("grid").tBodies[0];
    head.replaceChildren();
    rows.replaceChildren();
    const empty = $("tableEmpty");
    const explain = $("explain");
    const special = state.tab === "plan" || state.tab === "code" || state.tab === "log";
    $("grid").hidden = special;
    explain.hidden = !special;
    explain.replaceChildren();
    if (special) {
      empty.hidden = true;
      const ready = state.check && state.check.ok;
      if (state.tab === "log") {
        explain.append(state.log.length ? el("pre", "code-block", state.log.join("\n"))
          : el("p", "empty", $("optDebug").checked ? "Run the query to see what the engine prints."
            : "Turn on Debug in Engine options and run the query. The engine then prints every stage here."));
      } else if (!ready) {
        explain.append(el("p", "empty", "Write a query that passes the check to see this."));
      } else if (state.tab === "code") {
        explain.append(el("pre", "code-block", state.check.code));
      } else {
        const list = el("ol", "steps");
        for (const step of state.check.steps) {
          const item = el("li");
          item.append(el("strong", "", step.title), el("p", "", step.text));
          list.append(item);
        }
        explain.append(list);
      }
      updateTableNote();
      return;
    }

    let columns = [];
    let data = [];
    if (state.tab === "result") {
      columns = state.result.columns;
      data = state.result.rows;
      empty.textContent = !state.start ? "Run a query to see its rows here."
        : state.running ? "Waiting for the first rows…" : "The query returned no rows.";
    } else {
      const slot = state.tables[state.tab];
      if (slot && slot.info) {
        columns = slot.info.columns;
        data = slot.info.sample;
      }
      empty.textContent = "This file has no rows.";
    }
    if (columns.length) {
      const tr = el("tr");
      for (const column of columns) {
        const th = el("th", "", column);
        th.scope = "col";
        tr.append(th);
      }
      head.append(tr);
    }
    for (const values of data) rows.append(bodyRow(values));
    empty.hidden = data.length > 0;
    updateTableNote();
  }

  function appendRows(rows) {
    const room = MAX_ROWS_SHOWN - state.result.rows.length;
    if (room <= 0) return;
    const fresh = rows.slice(0, room).map((row) => row.v);
    state.result.rows.push(...fresh);
    if (state.tab === "result") {
      const host = $("grid").tBodies[0];
      for (const values of fresh) host.append(bodyRow(values));
      $("tableEmpty").hidden = state.result.rows.length > 0;
    }
  }

  function updateTableNote() {
    const note = $("tableNote");
    if (state.tab === "plan") {
      note.textContent = state.check && state.check.ok ? `This query runs in: ${state.check.how_label}` : "";
    } else if (state.tab === "code") {
      note.textContent = "The same run with the library, outside the app";
    } else if (state.tab === "log") {
      note.textContent = state.log.length ? "What the engine printed (debug=True)" : "";
    } else if (state.tab === "result") {
      const shown = state.result.rows.length;
      note.textContent = !state.start ? ""
        : state.result.total > shown ? `First ${num.format(shown)} of ${num.format(state.result.total)} rows. The CSV has them all.`
        : `${num.format(state.result.total)} ${state.result.total === 1 ? "row" : "rows"}`;
    } else {
      const slot = state.tables[state.tab];
      note.textContent = slot && slot.info ? `First ${slot.info.sample.length} rows of ${slot.info.name}` : "";
    }
  }

  function renderRuns() {
    const host = $("runs").tBodies[0];
    host.replaceChildren();
    const runs = state.runs.filter((run) => run.kind === "sql");
    $("runsEmpty").hidden = runs.length > 0;
    const top = Math.max(1, ...runs.map((run) => run.peak));
    for (const run of runs) {
      const tr = el("tr");
      tr.append(el("td", "", new Date(run.started_at * 1000).toLocaleTimeString()));
      const query = el("td", "query-cell");
      const load = el("button", "link-cell mono", run.sql.replace(/\s+/g, " "));
      load.type = "button";
      load.title = run.sql;
      load.addEventListener("click", () => { $("sql").value = run.sql; changed(); $("sql").focus(); });
      query.append(load);
      tr.append(query);
      const flags = run.options || {};
      tr.append(el("td", "", run.strategy_label + (flags.first_match_only ? " · first match" : "") + (flags.debug ? " · debug" : "")));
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

  $("addTable").addEventListener("click", () => {
    state.tables.push(newSlot());
    renderTables();
    state.tables[state.tables.length - 1].input.focus();
    save();
  });

  $("demoBtn").addEventListener("click", async () => {
    const button = $("demoBtn");
    button.disabled = true;
    button.textContent = "Generating…";
    try {
      const demo = await api("/api/demo", { rows: Number($("demoRows").value), sorted: $("demoSorted").checked });
      state.tables = [newSlot(demo.a, "catalog"), newSlot(demo.b, "feed")];
      if (demo.sorted) {
        Object.assign(state.tables[0], { mode: "sorted", sortedBy: "ean" });
        Object.assign(state.tables[1], { mode: "sorted", sortedBy: "barcode" });
      }
      state.tab = "result";
      renderTables();
      $("demoNote").textContent = demo.note;
      $("demoNote").hidden = false;
      if (!$("sql").value.trim()) $("sql").value = SAMPLE_SQL;
      await Promise.all(state.tables.map((slot) => inspect(slot)));
    } catch (err) {
      showBanner(err.message);
    }
    button.textContent = "Generate";
    button.disabled = false;
  });

  $("sql").addEventListener("input", changed);
  for (const id of ["optNative", "optThreads", "optPolars", "optFirst", "optDebug"]) $(id).addEventListener("change", changed);
  $("question").addEventListener("input", () => { save(); refresh(); });
  $("question").addEventListener("keydown", (event) => {
    if (event.key === "Enter" && !event.shiftKey && !event.ctrlKey && !event.metaKey) {
      event.preventDefault();
      ask();
    }
  });
  $("joinPreset").addEventListener("change", () => applyPreset($("joinPreset").value));
  $("askBtn").addEventListener("click", ask);
  $("runBtn").addEventListener("click", run);
  $("bannerClose").addEventListener("click", () => { $("banner").hidden = true; });

  document.addEventListener("keydown", (event) => {
    if ((event.ctrlKey || event.metaKey) && event.key === "Enter") {
      event.preventDefault();
      if (!state.running) run();
    }
  });

  async function boot() {
    $("demoFold").open = !localStorage.getItem("fc.sql");
    let saved = {};
    try {
      saved = JSON.parse(localStorage.getItem("fc.sql") || "{}") || {};
    } catch (err) {
      saved = {};
    }
    const tables = Array.isArray(saved.tables) ? saved.tables.filter((table) => table && table.path).slice(0, 12) : [];
    state.tables = tables.length ? tables.map((table) => Object.assign(newSlot(table.path, table.name), {
      mode: TABLE_MODES.some(([value]) => value === table.mode) ? table.mode : "file",
      sortedBy: table.sortedBy || "",
    })) : [newSlot()];
    $("sql").value = saved.sql || "";
    $("question").value = saved.question || "";
    const kept = saved.options || {};
    $("optNative").checked = kept.native !== false;
    $("optThreads").value = kept.threads || 0;
    $("optPolars").checked = Boolean(kept.polars);
    $("optFirst").checked = Boolean(kept.first_match_only);
    $("optDebug").checked = Boolean(kept.debug);
    renderTables();
    renderTabs();
    renderTable();
    renderRuns();
    refresh();

    try {
      state.config = await api("/api/query/config");
    } catch (err) {
      showBanner(err.message);
    }
    if (!state.config.native) {
      $("optNative").checked = false;
      $("optNative").disabled = true;
      $("optNativeNote").textContent = "The Rust extension (sse_native) is not installed, so queries run on the Python operators. It is built from the native folder of the repository with maturin.";
    }
    if (!state.config.polars) {
      $("optPolars").checked = false;
      $("optPolars").disabled = true;
      $("optPolarsNote").textContent = "Polars is not installed. Install it with: pip install polars";
    }
    if (state.config.cores) $("optThreadsNote").textContent = `0 uses every core (${state.config.cores} here).`;
    $("optThreads").disabled = !$("optNative").checked || $("optPolars").checked;
    if (!state.config.native) $("joinPreset").options[0].disabled = true;
    if (!state.config.polars) $("joinPreset").options[4].disabled = true;
    syncPreset();
    $("askNote").textContent = state.config.ask.configured
      ? `Your question and the table and column names go to OpenAI (${state.config.ask.model}). No rows from your files are sent.`
      : "To turn this on, put OPENAI_API_KEY=… in a .env file next to the app and restart it.";

    await Promise.all(state.tables.filter((slot) => slot.path).map((slot) => inspect(slot)));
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
