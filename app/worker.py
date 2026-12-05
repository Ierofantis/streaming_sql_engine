"""
Runs one comparison in its own process and reports progress as JSON lines.

A separate process gives each run its own memory figure (the resident set of
this process is the cost of the join and nothing else) and makes a run
cancellable by terminating it.
"""

import csv
import json
import os
import sys
import time
from typing import Any, Dict, List

import psutil

from .sources import ByteCounter, iter_rows
from ..storage.file_index import detect_format, normalize_key, read_csv_header

TICK_SECONDS = 0.2
ROWS_PER_TICK = 40
STRATEGY_LABELS = {
    "index": "File index join",
    "memory": "In-memory hash join",
    "merge": "Merge join",
    "merge_rust": "Merge join (Rust, all cores)",
    "merge_rust_1": "Merge join (Rust, 1 thread)",
}


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def build_query(spec: Dict[str, Any]) -> Dict[str, Any]:
    """Translate a comparison spec into engine SQL plus the output column list."""
    mode = spec["mode"]
    a, b = spec["a"], spec["b"]
    ka, kb = quote_ident(a["key"]), quote_ident(b["key"])

    selected: List[tuple] = []  # (side, column)
    if "select" in spec:
        pass  # a step of a comparison of several files names its columns itself
    elif mode == "matches":
        selected += [("a", c) for c in a["columns"]]
        selected += [("b", c) for c in b["columns"] if c != b["key"]]
    elif mode == "only_a":
        selected += [("a", c) for c in a["columns"]]
    elif mode == "only_b":
        selected += [("b", c) for c in b["columns"]]
    elif mode == "differ":
        selected.append(("a", a["key"]))
        for pair in spec["pairs"]:
            selected.append(("a", pair["a"]))
            selected.append(("b", pair["b"]))
    else:
        raise ValueError(f"Unknown comparison: {mode}")

    seen = set()
    columns = []
    for side, column in selected:
        if (side, column) in seen:
            continue
        seen.add((side, column))
        columns.append({"side": side.upper(), "name": column, "alias": f"{side.upper()}.{column}"})
    if "select" in spec:
        columns = [dict(c) for c in spec["select"]]

    select_sql = ",\n       ".join(
        f"{c['side'].lower()}.{quote_ident(c['name'])} AS {quote_ident(c['alias'])}" for c in columns
    )
    if mode in ("matches", "differ"):
        tail = f"FROM a\nJOIN b ON a.{ka} = b.{kb}"
    elif mode == "only_a":
        tail = f"FROM a\nLEFT JOIN b ON a.{ka} = b.{kb}\nWHERE b.{kb} IS NULL"
    else:
        tail = f"FROM b\nLEFT JOIN a ON b.{kb} = a.{ka}\nWHERE a.{ka} IS NULL"

    return {"sql": f"SELECT {select_sql}\n{tail}", "columns": columns}


def values_equal(left: Any, right: Any) -> bool:
    """Compare two cells: as numbers when both are numeric, as trimmed text otherwise."""
    lt = "" if left is None else str(left).strip()
    rt = "" if right is None else str(right).strip()
    if lt == rt:
        return True
    try:
        return abs(float(lt) - float(rt)) <= 1e-9
    except ValueError:
        return False


def _cell(value: Any) -> Any:
    if value is None or isinstance(value, (int, float, bool)):
        return value
    text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
    return text if len(text) <= 160 else text[:160] + "…"


def _run_native_merge(spec, query, aliases, pair_slots, counters, state, tick, emit, memory, started) -> None:
    """Merge join in the Rust extension (native/). Same messages as the Python strategies."""
    try:
        import sse_native
    except ImportError:
        raise RuntimeError(
            "The Rust extension is not installed. Build it from the 'native' folder with: "
            "maturin develop --release"
        ) from None

    mode = spec["mode"]
    probe, build = ("b", "a") if mode == "only_b" else ("a", "b")
    one_thread = spec["strategy"] == "merge_rust_1"
    label = (STRATEGY_LABELS["merge_rust_1"] if one_thread
             else f"Merge join (Rust, {sse_native.default_threads()} threads)")
    delimiters = {}
    for side in ("a", "b"):
        path = spec[side]["data_path"]
        if detect_format(path) == "jsonl":
            raise ValueError(
                f"The Rust merge join reads CSV and TSV files; file {side.upper()} is JSONL. "
                "Use the Python merge join instead."
            )
        delimiters[side] = read_csv_header(path)[1]
        counters[side].total = os.path.getsize(path)

    emit({
        "type": "start",
        "sql": query["sql"],
        "columns": query["columns"],
        "mode": mode,
        "strategy": "merge",  # the page draws both merge joins the same way
        "strategy_label": label,
        "probe": probe.upper(),
        "build": build.upper(),
        "baseline": memory(),
        "pid": os.getpid(),
    })
    state["phase"] = "joining"
    state["join_started"] = round(time.perf_counter() - started, 3)

    def progress(a_rows, a_bytes, b_rows, b_bytes, joined, out_rows, sample) -> None:
        counters["a"].rows, counters["a"].bytes = a_rows, a_bytes
        counters["b"].rows, counters["b"].bytes = b_rows, b_bytes
        state["joined"], state["out"] = joined, out_rows
        state["rows"] = state["rows"] + [{"v": values, "d": differing} for values, differing in sample]
        tick(force=True)

    sse_native.merge_join(
        spec["a"]["data_path"], spec["b"]["data_path"],
        spec["a"]["key"], spec["b"]["key"],
        mode, spec["output"], aliases,
        [(c["side"], c["name"]) for c in query["columns"]],
        pair_slots,
        delimiter_a=delimiters["a"], delimiter_b=delimiters["b"],
        progress=progress, sample_rows=ROWS_PER_TICK,
        threads=1 if one_thread else 0,
    )

    state["phase"] = "done"
    tick(force=True)
    emit({
        "type": "done",
        "elapsed": round(time.perf_counter() - started, 3),
        "join_started": state["join_started"],
        "probe_rows": counters[probe].rows,
        "build_rows": counters[build].rows,
        "joined": state["joined"],
        "out": state["out"],
        "peak": state["peak"],
    })


def _run_native_index(spec, query, aliases, pair_slots, counters, state, tick, emit, memory, started) -> None:
    """File index join in the Rust extension, for files in any order."""
    try:
        import sse_native
    except ImportError:
        raise RuntimeError(
            "The Rust extension is not installed. Build it from the 'native' folder with: "
            "maturin develop --release"
        ) from None

    mode = spec["mode"]
    probe, build = ("b", "a") if mode == "only_b" else ("a", "b")
    delimiters = {}
    for side in ("a", "b"):
        path = spec[side]["data_path"]
        if detect_format(path) == "jsonl":
            raise ValueError(
                f"The Rust file index join reads CSV and TSV files; file {side.upper()} is JSONL. "
                "Use the Python file index join instead."
            )
        delimiters[side] = read_csv_header(path)[1]
        counters[side].total = os.path.getsize(path)

    emit({
        "type": "start",
        "sql": query["sql"],
        "columns": query["columns"],
        "mode": mode,
        "strategy": "index",  # the page draws both file index joins the same way
        "strategy_label": f"File index join (Rust, {sse_native.default_threads()} threads)",
        "probe": probe.upper(),
        "build": build.upper(),
        "baseline": memory(),
        "pid": os.getpid(),
    })

    def progress(phase, build_rows, build_bytes, probe_rows, probe_bytes, joined, out_rows, sample) -> None:
        if phase == "joining" and state["phase"] == "indexing":
            state["join_started"] = round(time.perf_counter() - started, 3)
        state["phase"] = phase
        counters[build].rows, counters[build].bytes = build_rows, build_bytes
        counters[probe].rows, counters[probe].bytes = probe_rows, probe_bytes
        state["joined"], state["out"] = joined, out_rows
        state["rows"] = state["rows"] + [{"v": values, "d": differing} for values, differing in sample]
        tick(force=True)

    sse_native.index_join(
        spec["a"]["data_path"], spec["b"]["data_path"],
        spec["a"]["key"], spec["b"]["key"],
        mode, spec["output"], aliases,
        [(c["side"], c["name"]) for c in query["columns"]],
        pair_slots,
        delimiter_a=delimiters["a"], delimiter_b=delimiters["b"],
        progress=progress, sample_rows=ROWS_PER_TICK,
    )

    state["phase"] = "done"
    tick(force=True)
    emit({
        "type": "done",
        "elapsed": round(time.perf_counter() - started, 3),
        "join_started": state.get("join_started", 0),
        "probe_rows": counters[probe].rows,
        "build_rows": counters[build].rows,
        "joined": state["joined"],
        "out": state["out"],
        "peak": state["peak"],
    })


def _count_lines(path: str) -> int:
    """Data rows of a delimited file, counted as lines after the header."""
    lines = 0
    with open(path, "rb") as f:
        while chunk := f.read(1 << 22):
            lines += chunk.count(b"\n")
    return max(lines - 1, 0)


def _sql_text(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _run_duckdb(spec, query, aliases, pair_slots, counters, state, tick, emit, memory, started, line_counts) -> None:
    """
    The same comparison run by DuckDB, as a reference point.

    DuckDB runs one statement that reads both files, joins them and writes
    the CSV. It reports only an overall percentage, so both file bars move
    together, and rows are shown once the result is written. Its output is
    not in the order of file A.
    """
    try:
        import duckdb
    except ImportError:
        raise RuntimeError("DuckDB is not installed. Install it with: pip install duckdb") from None
    import threading

    mode = spec["mode"]
    probe, build = ("b", "a") if mode == "only_b" else ("a", "b")
    reads = {}
    for side in ("a", "b"):
        path = spec[side]["data_path"]
        if detect_format(path) == "jsonl":
            raise ValueError(f"The DuckDB comparison reads CSV and TSV files; file {side.upper()} is JSONL.")
        delimiter = read_csv_header(path)[1]
        reads[side] = (f"read_csv({_sql_text(path)}, delim={_sql_text(delimiter)}, header=true, "
                       f"all_varchar=true, quote='\"', escape='\"')")
        counters[side].total = os.path.getsize(path)

    def column(side: str, name: str) -> str:
        return f"{side.lower()}.{quote_ident(name)}"

    ka, kb = f"trim({column('a', spec['a']['key'])})", f"trim({column('b', spec['b']['key'])})"
    select = ", ".join(f"{column(c['side'], c['name'])} AS {quote_ident(c['alias'])}" for c in query["columns"])
    joined_on = f"{ka} = {kb} AND {ka} <> ''"
    if mode == "matches":
        body = f"SELECT {select} FROM {reads['a']} a JOIN {reads['b']} b ON {joined_on}"
    elif mode == "only_a":
        body = f"SELECT {select} FROM {reads['a']} a ANTI JOIN {reads['b']} b ON {joined_on}"
    elif mode == "only_b":
        body = f"SELECT {select} FROM {reads['b']} b ANTI JOIN {reads['a']} a ON {joined_on}"
    else:
        differs = []
        for pair in spec["pairs"]:
            left = f"trim(coalesce({column('a', pair['a'])}, ''))"
            right = f"trim(coalesce({column('b', pair['b'])}, ''))"
            differs.append(
                f"NOT ({left} = {right} OR coalesce(abs(try_cast({left} AS DOUBLE) - "
                f"try_cast({right} AS DOUBLE)) <= 1e-9, false))"
            )
        body = (f"SELECT {select} FROM {reads['a']} a JOIN {reads['b']} b ON {joined_on} "
                f"WHERE {' OR '.join(differs)}")
    statement = f"COPY ({body}) TO {_sql_text(spec['output'])} (FORMAT CSV, HEADER)"

    emit({
        "type": "start",
        "sql": body,
        "columns": query["columns"],
        "mode": mode,
        "strategy": "merge",  # drawn as two files read side by side, with no index phase
        "strategy_label": f"DuckDB {duckdb.__version__} ({os.cpu_count()} threads)",
        "probe": probe.upper(),
        "build": build.upper(),
        "baseline": memory(),
        "pid": os.getpid(),
    })
    state["phase"] = "joining"
    state["join_started"] = round(time.perf_counter() - started(), 3)

    connection = duckdb.connect()
    connection.execute("SET enable_progress_bar = true")
    connection.execute("SET enable_progress_bar_print = false")
    outcome: Dict[str, Any] = {}

    def work() -> None:
        try:
            outcome["rows"] = connection.execute(statement).fetchone()[0]
        except Exception as exc:  # re-raised on the main thread
            outcome["error"] = exc

    def show(share: float) -> None:
        for side in ("a", "b"):
            counters[side].bytes = int(counters[side].total * share)
            counters[side].rows = int(line_counts[side] * share)

    thread = threading.Thread(target=work, daemon=True)
    thread.start()
    while thread.is_alive():
        thread.join(TICK_SECONDS)
        try:
            share = max(0.0, min(connection.query_progress() / 100.0, 0.99))
        except Exception:
            share = 0.0
        show(share)
        tick(force=True)
    if "error" in outcome:
        raise outcome["error"]
    finished = time.perf_counter()

    show(1.0)
    state["out"] = int(outcome["rows"])
    # Matched rows are only known as such for the plain match; otherwise report what was written.
    state["joined"] = state["out"]
    with open(spec["output"], "r", newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        next(reader, None)
        for values in reader:
            differing: List[int] = []
            for left, right in pair_slots:
                if not values_equal(values[left], values[right]):
                    differing += [left, right]
            state["rows"].append({"v": [_cell(v) for v in values], "d": differing})
            if len(state["rows"]) >= 300:
                break
    connection.close()

    state["phase"] = "done"
    elapsed = round(finished - started(), 3)
    rss = memory()
    emit({
        "type": "tick", "phase": "done", "elapsed": elapsed,
        "probe_rows": counters[probe].rows, "probe_bytes": counters[probe].bytes,
        "probe_total": counters[probe].total,
        "build_rows": counters[build].rows, "build_bytes": counters[build].bytes,
        "build_total": counters[build].total,
        "joined": state["joined"], "out": state["out"], "rss": rss, "peak": state["peak"],
        "rows": state["rows"],
    })
    emit({
        "type": "done",
        "elapsed": elapsed,
        "join_started": state["join_started"],
        "probe_rows": counters[probe].rows,
        "build_rows": counters[build].rows,
        "joined": state["joined"],
        "out": state["out"],
        "peak": state["peak"],
    })


LETTERS = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"


def plan_chain(spec: Dict[str, Any]) -> Dict[str, Any]:
    """
    Plan a comparison of more than two files as one two-file join per extra file.

    The first file in the order is joined with the second, the result with the
    third, and so on. Every step keeps only the columns the final result needs.
    Returns the SQL of the whole comparison (for display), the final columns and
    the steps.
    """
    files, mode = spec["files"], spec["mode"]
    count = len(files)
    letter = [LETTERS[i] for i in range(count)]
    alias = lambda i, column: f"{letter[i]}.{column}"  # noqa: E731

    if mode == "only":
        base = spec.get("target", 0)
    elif mode in ("matches", "differ"):
        base = 0
    else:
        raise ValueError(f"Unknown comparison: {mode}")
    order = [base] + [i for i in range(count) if i != base]

    # Columns each file contributes, in the order they are first needed.
    wanted: Dict[int, List[str]] = {i: [] for i in range(count)}
    final: List[tuple] = []  # (file, column)

    def want(i: int, column: str, shown: bool = True) -> None:
        if column not in wanted[i]:
            wanted[i].append(column)
        if shown and (i, column) not in final:
            final.append((i, column))

    if mode == "matches":
        for i in order:
            for column in files[i]["columns"]:
                if i == base or column != files[i]["key"]:
                    want(i, column)
    elif mode == "only":
        for column in files[base]["columns"]:
            want(base, column)
    else:
        want(base, files[base]["key"])
        for pair in spec["pairs"]:
            want(0, pair["a"])
            want(pair["file"], pair["b"])
    want(base, files[base]["key"], shown=False)  # every step joins on it

    columns = [{"side": letter[i], "name": c, "alias": alias(i, c)} for i, c in final]
    aliases = [c["alias"] for c in columns]
    pair_slots = []
    if mode == "differ":
        for pair in spec["pairs"]:
            pair_slots.append((aliases.index(alias(0, pair["a"])), aliases.index(alias(pair["file"], pair["b"]))))

    steps = []
    carried = [(base, c) for c in wanted[base]]
    for position, i in enumerate(order[1:], 1):
        last = position == count - 1
        first = position == 1
        left = [{"side": "A", "name": c if first else alias(f, c), "alias": alias(f, c)} for f, c in carried]
        right = [{"side": "B", "name": c, "alias": alias(i, c)} for c in wanted[i]] if mode != "only" else []
        select = left + right
        if last:
            by_alias = {c["alias"]: c for c in select}
            select = [by_alias[a] for a in aliases]
        steps.append({
            "file": i,
            "mode": "only_a" if mode == "only" else ("differ" if mode == "differ" and last else "matches"),
            "left_key": files[base]["key"] if first else alias(base, files[base]["key"]),
            "left_columns": files[base]["columns"] if first else [alias(f, c) for f, c in carried],
            "select": select,
            "pair_slots": pair_slots if last else [],
        })
        if mode != "only":
            carried += [(i, c) for c in wanted[i]]

    q = quote_ident
    table = [letter[i].lower() for i in range(count)]
    select_sql = ",\n       ".join(f"{c['side'].lower()}.{q(c['name'])} AS {q(c['alias'])}" for c in columns)
    key = lambda i: f"{table[i]}.{q(files[i]['key'])}"  # noqa: E731
    lines = [f"SELECT {select_sql}", f"FROM {table[base]}"]
    for i in order[1:]:
        lines.append(f"{'LEFT JOIN' if mode == 'only' else 'JOIN'} {table[i]} ON {key(base)} = {key(i)}")
    if mode == "only":
        lines.append("WHERE " + "\n  AND ".join(f"{key(i)} IS NULL" for i in order[1:]))
    sql = "\n".join(lines)
    if mode == "differ":
        sql += "\n-- then keep the rows where a compared pair of columns differs"
    sql += f"\n-- run as {count - 1} joins, one file at a time"
    return {"sql": sql, "columns": columns, "steps": steps, "order": order, "base": base}


def _run_chain(spec: Dict[str, Any], emit) -> None:
    """Compare more than two files: join them one at a time, each step feeding the next."""
    files = spec["files"]
    plan = plan_chain(spec)
    steps = plan["steps"]
    base = plan["base"]
    base_letter = LETTERS[base]
    total = {"elapsed": 0.0, "rows": 0, "peak": 0, "join_started": None}
    left_path = files[base]["data_path"]
    temporary: List[str] = []

    try:
        for number, step in enumerate(steps, 1):
            last = number == len(steps)
            right = files[step["file"]]
            right_letter = LETTERS[step["file"]]
            # Intermediate files keep a .csv name: on Windows an unknown extension
            # made closing the file take about a second.
            stem, extension = os.path.splitext(spec["output"])
            output = spec["output"] if last else f"{stem}.step{number}{extension or '.csv'}"
            if not last:
                temporary.append(output)
            offset = total["elapsed"]
            step_rows = {"n": 0}

            def forward(message: Dict[str, Any], number=number, last=last, right_letter=right_letter,
                        offset=offset, step_rows=step_rows) -> None:
                kind = message["type"]
                if kind == "start":
                    head = {
                        "step": number, "steps": len(steps),
                        "probe": base_letter, "build": right_letter,
                        "probe_name": f"file {base_letter}" if number == 1 else "the result so far",
                        "strategy": message["strategy"], "strategy_label": message["strategy_label"],
                    }
                    if number == 1:
                        emit(dict(message, **head, sql=plan["sql"], columns=plan["columns"],
                                  mode=spec["mode"], mode_label=spec.get("mode_label", "")))
                    else:
                        emit(dict(head, type="step", elapsed=round(offset, 3)))
                elif kind == "tick":
                    total["peak"] = max(total["peak"], message["peak"])
                    step_rows["n"] = message["probe_rows"] + message["build_rows"]
                    message = dict(message, elapsed=round(message["elapsed"] + offset, 3),
                                   peak=total["peak"], step=number)
                    if not last:
                        message["rows"] = []
                        if message["phase"] == "done":
                            message["phase"] = "joining"
                    emit(message)
                elif kind == "done":
                    if total["join_started"] is None:
                        total["join_started"] = message.get("join_started", 0)
                    total["elapsed"] = offset + message["elapsed"]
                    total["rows"] += message["probe_rows"] + message["build_rows"]
                    total["peak"] = max(total["peak"], message["peak"])
                    if last:
                        emit(dict(message, elapsed=round(total["elapsed"], 3), peak=total["peak"],
                                  join_started=total["join_started"],
                                  probe_rows=total["rows"], build_rows=0))
                else:
                    emit(message)

            _run_pair({
                "mode": step["mode"],
                "strategy": spec["strategy"],
                "output": output,
                "pairs": [],
                "select": step["select"],
                "pair_slots": step["pair_slots"],
                "a": {"path": left_path, "data_path": left_path, "key": step["left_key"],
                      "columns": step["left_columns"]},
                "b": right,
            }, forward)
            if number > 1:  # the intermediate file this step read is no longer needed
                try:
                    os.remove(left_path)
                    temporary.remove(left_path)
                except (OSError, ValueError):
                    pass
            left_path = output
    finally:
        for path in temporary:
            try:
                os.remove(path)
            except OSError:
                pass


def run(spec: Dict[str, Any], out) -> None:
    def emit(message: Dict[str, Any]) -> None:
        out.write(json.dumps(message, ensure_ascii=False) + "\n")
        out.flush()

    if spec.get("kind") == "sql":
        from .sqlrun import run_query
        run_query(spec, emit)
    elif len(spec.get("files", [])) > 2:
        if spec["strategy"] == "duckdb":
            raise ValueError("The DuckDB comparison is set up for two files. Choose another join strategy.")
        _run_chain(spec, emit)
    else:
        _run_pair(spec, emit)


def _run_pair(spec: Dict[str, Any], emit) -> None:
    from ..engine import Engine

    process = psutil.Process()
    mode, strategy = spec["mode"], spec["strategy"]
    probe, build = ("b", "a") if mode == "only_b" else ("a", "b")
    counters = {"a": ByteCounter(), "b": ByteCounter()}
    index = {"rows": 0, "bytes": 0, "total": 0}
    state = {"phase": "joining" if strategy.startswith("merge") else "indexing",
             "joined": 0, "out": 0, "peak": 0, "last": 0.0, "rows": []}
    started = time.perf_counter()

    def memory() -> int:
        """
        Private memory of this process, in bytes.

        File cache is left out on purpose: both the pages of a memory-mapped
        file and the cache behind ordinary reads belong to the operating
        system, so counting one and not the other would skew the comparison
        between join strategies.
        """
        info = process.memory_info()
        if hasattr(info, "private"):  # Windows
            current = info.private
            state["peak"] = max(state["peak"], getattr(info, "peak_pagefile", 0) or current)
        else:
            current = info.rss - getattr(info, "shared", 0)
            state["peak"] = max(state["peak"], current)
        return current

    def tick(force: bool = False) -> None:
        now = time.perf_counter()
        if not force and now - state["last"] < TICK_SECONDS:
            return
        state["last"] = now
        if strategy == "index":
            build_rows, build_bytes, build_total = index["rows"], index["bytes"], index["total"]
        else:
            c = counters[build]
            build_rows, build_bytes, build_total = c.rows, c.bytes, c.total
        rss = memory()
        emit({
            "type": "tick",
            "phase": state["phase"],
            "elapsed": round(now - started, 3),
            "probe_rows": counters[probe].rows,
            "probe_bytes": counters[probe].bytes,
            "probe_total": counters[probe].total,
            "build_rows": build_rows,
            "build_bytes": build_bytes,
            "build_total": build_total,
            "joined": state["joined"],
            "out": state["out"],
            "rss": rss,
            "peak": state["peak"],
            "rows": state["rows"],
        })
        state["rows"] = []

    def on_index_progress(rows: int, done: int, total: int) -> None:
        index["rows"], index["bytes"], index["total"] = rows, done, total
        tick()

    def make_source(side: str):
        info = spec[side]
        key = info["key"]
        counter = counters[side]
        label = f"File {side.upper()}"
        sorted_input = strategy == "merge"

        def source():
            previous = None
            seen = 0
            for row in iter_rows(info["data_path"], counter):
                text = normalize_key(row.get(key))
                if sorted_input:
                    if not text:
                        continue  # a merge join cannot place a row without a key
                    if previous is not None and text < previous:
                        raise ValueError(
                            f"{label} is not sorted by '{key}': row {counter.rows:,} has "
                            f"'{text}' after '{previous}'. Merge join needs both files sorted "
                            f"by the key as text. Use the file index join instead."
                        )
                    previous = text
                row[key] = text or None
                seen += 1
                if not seen & 2047:
                    tick()
                yield row

        return source

    query = build_query(spec)
    aliases = [c["alias"] for c in query["columns"]]
    pair_slots = []
    if "pair_slots" in spec:
        pair_slots = [tuple(slots) for slots in spec["pair_slots"]]
    elif mode == "differ":
        for pair in spec["pairs"]:
            pair_slots.append((aliases.index(f"A.{pair['a']}"), aliases.index(f"B.{pair['b']}")))

    if strategy == "duckdb":
        # Row counts for the progress display are taken before the clock starts,
        # so they are not charged to DuckDB.
        line_counts = {side: _count_lines(spec[side]["data_path"]) for side in ("a", "b")}
        started = time.perf_counter()
        _run_duckdb(spec, query, aliases, pair_slots, counters, state, tick, emit, memory,
                    lambda: started, line_counts)
        return

    if strategy == "index_rust":
        _run_native_index(spec, query, aliases, pair_slots, counters, state, tick, emit, memory, started)
        return

    if strategy in ("merge_rust", "merge_rust_1"):
        _run_native_merge(spec, query, aliases, pair_slots, counters, state, tick, emit, memory, started)
        return

    if strategy == "merge":
        # Fail in the first second, not after streaming millions of rows:
        # check the start of both files for order before the join begins.
        for side in ("a", "b"):
            key = spec[side]["key"]
            previous = None
            for n, row in enumerate(iter_rows(spec[side]["data_path"], ByteCounter()), 1):
                text = normalize_key(row.get(key))
                if text:
                    if previous is not None and text < previous:
                        raise ValueError(
                            f"File {side.upper()} is not sorted by '{key}': row {n:,} has "
                            f"'{text}' after '{previous}'. Merge join needs both files sorted "
                            f"by the key as text. Use the file index join instead."
                        )
                    previous = text
                if n >= 5000:
                    break

    engine = Engine()
    for side in ("a", "b"):
        options: Dict[str, Any] = {}
        if strategy == "merge":
            options["ordered_by"] = spec[side]["key"]
        elif strategy == "index" and side == build:
            options["filename"] = spec[side]["data_path"]
            options["on_index_progress"] = on_index_progress
        engine.register(side, make_source(side), **options)

    emit({
        "type": "start",
        "sql": query["sql"],
        "columns": query["columns"],
        "mode": mode,
        "strategy": strategy,
        "strategy_label": STRATEGY_LABELS[strategy],
        "probe": probe.upper(),
        "build": build.upper(),
        "baseline": memory(),
        "pid": process.pid,
    })

    with open(spec["output"], "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(aliases)

        results = engine.query(query["sql"])  # builds the index for index/memory strategies
        state["phase"] = "joining"
        state["join_started"] = round(time.perf_counter() - started, 3)
        tick(force=True)

        pending = state["rows"]
        for row in results:
            state["joined"] += 1
            values = [row.get(alias) for alias in aliases]
            differing: List[int] = []
            if pair_slots:
                for left, right in pair_slots:
                    if not values_equal(values[left], values[right]):
                        differing += [left, right]
                if not differing:
                    continue
            writer.writerow(["" if v is None else v for v in values])
            state["out"] += 1
            pending = state["rows"]
            if len(pending) < ROWS_PER_TICK:
                pending.append({"v": [_cell(v) for v in values], "d": differing})
            if not state["out"] & 255:
                tick()

    state["phase"] = "done"
    tick(force=True)
    elapsed = time.perf_counter() - started
    emit({
        "type": "done",
        "elapsed": round(elapsed, 3),
        "join_started": state.get("join_started", 0),
        "probe_rows": counters[probe].rows,
        "build_rows": index["rows"] if strategy == "index" else counters[build].rows,
        "joined": state["joined"],
        "out": state["out"],
        "peak": state["peak"],
    })


def main(spec_path: str) -> int:
    # Protocol messages go to the real stdout; anything the engine prints goes to stderr.
    out = sys.stdout
    sys.stdout = sys.stderr
    try:
        out.reconfigure(encoding="utf-8")
    except AttributeError:
        pass
    with open(spec_path, "r", encoding="utf-8") as f:
        spec = json.load(f)
    try:
        run(spec, out)
        return 0
    except Exception as exc:  # reported to the UI, with the traceback on stderr
        import traceback
        traceback.print_exc()
        out.write(json.dumps({"type": "error", "message": str(exc) or type(exc).__name__}) + "\n")
        out.flush()
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
