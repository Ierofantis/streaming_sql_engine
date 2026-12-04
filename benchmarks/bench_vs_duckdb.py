"""
Benchmark: joining two CSV files by a key, streaming-sql-engine's Rust
kernels against DuckDB.

    python benchmarks/bench_vs_duckdb.py                 # 1M rows, 5 repeats
    python benchmarks/bench_vs_duckdb.py --rows 5000000
    python benchmarks/bench_vs_duckdb.py --shapes shuffled,wide --modes matches,differ

What is measured
    One job: read two CSV files, join them on a key, write the result as CSV.
    Time is wall-clock around that job only (no interpreter start, no imports).
    Memory is the peak of the process that ran it.

How it is kept fair
    - Every run is a fresh process, so peak memory belongs to that run alone.
    - Both input files are read once beforehand, so every engine starts with
      them in the operating system's file cache.
    - Runs are repeated and interleaved (engine order rotates each round), and
      the table shows the median with the fastest and slowest run.
    - Engines must agree: row counts always, and an order-independent checksum
      of the output for the engines that keep values as text.
    - DuckDB is run three ways: reading columns as text like this engine does
      ("duckdb"), the same without keeping input order ("duckdb-unordered"),
      and with its own type detection as most people would write it
      ("duckdb-typed"). --duckdb-memory-limit adds a memory-capped run.

Needs: duckdb, psutil and the sse_native extension (native/, maturin develop --release).
"""

import argparse
import csv
import datetime
import json
import math
import os
import platform
import statistics
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
KEY_BASE = 5_200_000_000_000
BRANDS = ["Aldera", "Brontis", "Calyx", "Dorvik", "Elmar", "Fenwick", "Galdo", "Hestia", "Ionis", "Jurek"]
NOUNS = ["Speaker", "Adapter", "Drive", "Lamp", "Kettle", "Hose", "Drill", "Stapler", "Puzzle", "Bottle"]
CATEGORIES = ["Audio", "Cables", "Storage", "Lighting", "Kitchen", "Garden", "Tools", "Office", "Toys", "Sport"]
SUPPLIERS = ["Nordwind Trading", "Meridian Supply", "Kastro Wholesale"]
FILLER = "quiet copper lantern drifts over the harbour while the tide turns and the gulls argue "

SHAPES = {
    "shuffled": "A in key order, B shuffled; 96% of A has one match",
    "both_shuffled": "A and B both shuffled; 96% of A has one match",
    "sorted": "A and B both in key order; 96% of A has one match",
    "wide": "like shuffled, with a long text column in each file (about 4x the bytes per row)",
    "duplicates": "B repeats each key about three times; A is unique",
    "sparse": "like shuffled, but only 10% of A has a match",
}
MODES = ["matches", "only_a", "only_b", "differ"]
ENGINES = ["sse-index", "sse-merge", "duckdb", "duckdb-unordered", "duckdb-typed"]
PYTHON_ENGINES = {"py-index": "index", "py-memory": "memory", "py-merge": "merge"}


# ------------------------------------------------------------------- data

def _coprime_step(n: int) -> int:
    step = int(n * 0.6180339887) | 1
    while math.gcd(step, n) != 1:
        step += 2
    return step


def _name(i: int) -> str:
    return f"{BRANDS[i % 10]} {NOUNS[(i // 10) % 10]} {100 + i % 900}"


def _price(i: int) -> float:
    return round(4.9 + (i * 37 % 19_900) / 100, 2)


def _text(i: int, length: int) -> str:
    return (f"{i:08d} " + FILLER * 4)[:length]


def generate(shape: str, rows: int, folder: Path):
    """Write the two files for a shape (once) and return their paths."""
    folder.mkdir(parents=True, exist_ok=True)
    a_path = folder / f"{shape}_{rows}_a.csv"
    b_path = folder / f"{shape}_{rows}_b.csv"
    if a_path.exists() and b_path.exists():
        return a_path, b_path

    wide = shape == "wide"
    step_a = _coprime_step(rows)
    with open(a_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["id", "name", "category", "price", "stock"] + (["description"] if wide else []))
        for n in range(rows):
            i = (n * step_a + 3) % rows if shape == "both_shuffled" else n
            row = [KEY_BASE + i, _name(i), CATEGORIES[(i // 7) % 10], f"{_price(i):.2f}", i * 13 % 250]
            if wide:
                row.append(_text(i, 240))
            w.writerow(row)

    total = rows + rows // 50  # B also has 2% keys that A does not have
    step_b = _coprime_step(total)
    with open(b_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["id", "title", "price", "qty", "supplier"] + (["notes"] if wide else []))
        for n in range(total):
            i = n if shape == "sorted" else (n * step_b + 7) % total
            if i < rows and i % 25 == 3:
                continue  # 4% of A is missing from B
            key = i
            if shape == "duplicates":
                key = i % max(rows // 3, 1)
            elif shape == "sparse" and i % 10:
                key = i + 10 * total  # not in A
            price = _price(i)
            if i % 33 == 5:
                price = round(price * 1.08 + 0.5, 2)
            row = [KEY_BASE + key, _name(i), f"{price:.2f}", i * 29 % 400, SUPPLIERS[i % 3]]
            if wide:
                row.append(_text(i, 160))
            w.writerow(row)
    return a_path, b_path


def columns_of(path: Path):
    with open(path, "r", newline="", encoding="utf-8") as f:
        return next(csv.reader(f))


def plan(mode: str, cols_a, cols_b):
    """Output columns as (side, name) and the pair of slots compared by 'differ'."""
    if mode == "matches":
        out = [("A", c) for c in cols_a] + [("B", c) for c in cols_b if c != "id"]
    elif mode == "only_a":
        out = [("A", c) for c in cols_a]
    elif mode == "only_b":
        out = [("B", c) for c in cols_b]
    elif mode == "differ":
        out = [("A", "id"), ("A", "price"), ("B", "price")]
    else:
        raise ValueError(f"Unknown mode: {mode}")
    return out, ([(1, 2)] if mode == "differ" else [])


# ------------------------------------------------------------------ child

def _peak_memory():
    """Peak memory of this process in bytes, and what kind of figure it is."""
    import psutil

    info = psutil.Process().memory_info()
    if hasattr(info, "peak_pagefile"):  # Windows: private commit, excludes mapped file pages
        return info.peak_pagefile, "peak private bytes"
    import resource

    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return (peak if sys.platform == "darwin" else peak * 1024), "peak resident set (includes mapped file pages)"


def _duckdb_sql(mode, cols_a, cols_b, a, b, typed):
    out, _ = plan(mode, cols_a, cols_b)
    select = ", ".join(f'{side.lower()}."{name}" AS "{side}.{name}"' for side, name in out)

    def read(path):
        literal = "'" + str(path).replace("'", "''") + "'"
        return f"read_csv({literal})" if typed else f"read_csv({literal}, header=true, all_varchar=true)"

    if typed:
        on = "a.id = b.id"
        differs = "a.price <> b.price"
    else:
        on = "trim(a.id) = trim(b.id) AND trim(a.id) <> ''"
        left, right = "trim(coalesce(a.price, ''))", "trim(coalesce(b.price, ''))"
        differs = (f"NOT ({left} = {right} OR coalesce(abs(try_cast({left} AS DOUBLE) - "
                   f"try_cast({right} AS DOUBLE)) <= 1e-9, false))")
    if mode == "matches":
        return f"SELECT {select} FROM {read(a)} a JOIN {read(b)} b ON {on}"
    if mode == "only_a":
        return f"SELECT {select} FROM {read(a)} a ANTI JOIN {read(b)} b ON {on}"
    if mode == "only_b":
        return f"SELECT {select} FROM {read(b)} b ANTI JOIN {read(a)} a ON {on}"
    return f"SELECT {select} FROM {read(a)} a JOIN {read(b)} b ON {on} WHERE {differs}"


def child(engine: str, a: str, b: str, out: str, mode: str, memory_limit: str) -> None:
    cols_a, cols_b = columns_of(Path(a)), columns_of(Path(b))
    if engine in PYTHON_ENGINES:
        # The pure-Python joins, run the way the File Compare app runs them.
        import io

        try:
            from streaming_sql_engine.app.worker import run
        except ImportError:
            sys.path.insert(0, str(HERE.parent.parent))
            from streaming_sql_engine.app.worker import run
        spec = {"mode": mode, "strategy": PYTHON_ENGINES[engine], "output": out,
                "pairs": [{"a": "price", "b": "price"}] if mode == "differ" else [],
                "a": {"path": a, "data_path": a, "key": "id", "columns": cols_a},
                "b": {"path": b, "data_path": b, "key": "id", "columns": cols_b}}
        messages = io.StringIO()
        run(spec, messages)
        done = json.loads(messages.getvalue().strip().splitlines()[-1])
        if done.get("type") != "done":
            raise RuntimeError(done.get("message", "run did not finish"))
        elapsed, rows, threads = done["elapsed"], done["out"], 1
    elif engine.startswith("sse"):
        import sse_native

        out_columns, pairs = plan(mode, cols_a, cols_b)
        header = [f"{side}.{name}" for side, name in out_columns]
        join = sse_native.merge_join if engine.startswith("sse-merge") else sse_native.index_join
        threads = 1 if engine.endswith("-1t") else 0
        started = time.perf_counter()
        result = join(a, b, "id", "id", mode, out, header, out_columns, pairs, threads=threads)
        elapsed = time.perf_counter() - started
        rows, threads = result["out"], result["threads"]
    else:
        import duckdb

        connection = duckdb.connect()
        if engine == "duckdb-unordered":
            connection.execute("SET preserve_insertion_order = false")
        if engine == "duckdb-limit":
            connection.execute(f"SET memory_limit = '{memory_limit}'")
        sql = _duckdb_sql(mode, cols_a, cols_b, a, b, typed=engine == "duckdb-typed")
        target = "'" + out.replace("'", "''") + "'"
        started = time.perf_counter()
        rows = connection.execute(f"COPY ({sql}) TO {target} (FORMAT CSV, HEADER)").fetchone()[0]
        elapsed = time.perf_counter() - started
        threads = connection.execute("SELECT current_setting('threads')").fetchone()[0]
    peak, kind = _peak_memory()
    print(json.dumps({"seconds": elapsed, "rows": int(rows), "peak": peak, "memory_kind": kind,
                      "threads": int(threads)}))


# ----------------------------------------------------------------- parent

def run_once(engine, a, b, out, mode, memory_limit, timeout):
    command = [sys.executable, str(Path(__file__).resolve()), "--child", engine, str(a), str(b), str(out),
               mode, memory_limit or "-"]
    try:
        done = subprocess.run(command, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return {"error": f"timed out after {timeout} s"}
    if done.returncode != 0:
        lines = (done.stderr or done.stdout).strip().splitlines()
        return {"error": lines[-1][:200] if lines else f"exit code {done.returncode}"}
    return json.loads(done.stdout.strip().splitlines()[-1])


def checksum(path: Path):
    """Row count and an order-independent checksum of a CSV file's data rows."""
    total, count = 0, 0
    with open(path, "r", newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        next(reader, None)
        for row in reader:
            total = (total + hash(tuple(row))) & 0xFFFFFFFFFFFFFFFF
            count += 1
    return count, total


def warm(path: Path) -> None:
    with open(path, "rb") as f:
        while f.read(1 << 24):
            pass


def environment():
    import psutil

    info = {
        "date": datetime.datetime.now().isoformat(timespec="seconds"),
        "platform": platform.platform(),
        "processor": platform.processor() or platform.machine(),
        "cores": f"{psutil.cpu_count(logical=False)} physical, {psutil.cpu_count()} logical",
        "ram_gb": round(psutil.virtual_memory().total / 2 ** 30, 1),
        "python": platform.python_version(),
    }
    try:
        import duckdb
        info["duckdb"] = duckdb.__version__
    except ImportError:
        info["duckdb"] = "not installed"
    try:
        import sse_native
        info["sse_native"] = sse_native.__version__
    except ImportError:
        info["sse_native"] = "not installed"
    return info


def main() -> int:
    parser = argparse.ArgumentParser(description="Benchmark CSV joins: streaming-sql-engine (Rust) against DuckDB.")
    parser.add_argument("--rows", type=int, default=1_000_000, help="rows in file A (default 1,000,000)")
    parser.add_argument("--repeats", type=int, default=5, help="runs per engine (default 5)")
    parser.add_argument("--shapes", default=",".join(SHAPES), help="comma list of: " + ", ".join(SHAPES))
    parser.add_argument("--modes", default="matches", help="comma list of: " + ", ".join(MODES))
    parser.add_argument("--engines", default=",".join(ENGINES),
                        help="comma list; also available: sse-index-1t, sse-merge-1t")
    parser.add_argument("--python", action="store_true",
                        help="also run the pure-Python joins (py-index, py-memory, py-merge); slow")
    parser.add_argument("--python-repeats", type=int, default=1, help="runs per Python join (default 1)")
    parser.add_argument("--duckdb-memory-limit", default="", help="add a DuckDB run capped at e.g. 500MB")
    parser.add_argument("--data-dir", default=str(HERE / "data"))
    parser.add_argument("--results-dir", default=str(HERE / "results"))
    parser.add_argument("--no-checksum", action="store_true", help="compare row counts only")
    parser.add_argument("--timeout", type=int, default=900, help="seconds allowed per run")
    args = parser.parse_args()

    shapes = [s for s in args.shapes.split(",") if s]
    modes = [m for m in args.modes.split(",") if m]
    engines = [e for e in args.engines.split(",") if e]
    if args.python:
        engines = list(PYTHON_ENGINES) + engines
    if args.duckdb_memory_limit:
        engines.append("duckdb-limit")
    for name, known in ((shapes, SHAPES), (modes, MODES)):
        unknown = [x for x in name if x not in known]
        if unknown:
            parser.error(f"unknown: {', '.join(unknown)}")

    env = environment()
    if "not installed" in (env["duckdb"], env["sse_native"]):
        print(f"Missing: duckdb {env['duckdb']}, sse_native {env['sse_native']}", file=sys.stderr)
        return 2

    data_dir, results_dir = Path(args.data_dir), Path(args.results_dir)
    results_dir.mkdir(parents=True, exist_ok=True)
    out_dir = data_dir / "out"
    out_dir.mkdir(parents=True, exist_ok=True)
    report = {"environment": env, "rows": args.rows, "repeats": args.repeats, "cases": []}
    lines = [
        "# CSV join benchmark: streaming-sql-engine (Rust kernels) against DuckDB",
        "",
        f"- Date: {env['date']}",
        f"- Machine: {env['processor']}, {env['cores']} cores, {env['ram_gb']} GB RAM, {env['platform']}",
        f"- Versions: Python {env['python']}, DuckDB {env['duckdb']}, sse_native {env['sse_native']}",
        f"- Rows in file A: {args.rows:,}; runs per engine: {args.repeats}; each run in a fresh process, "
        "input files in the file cache",
        "- Job: read two CSV files, join on `id`, write the result as CSV",
        "",
    ]

    for shape in shapes:
        print(f"[{shape}] generating data ...", file=sys.stderr)
        a, b = generate(shape, args.rows, data_dir)
        warm(a)
        warm(b)
        size = (a.stat().st_size + b.stat().st_size) / 2 ** 20
        for mode in modes:
            usable = [e for e in engines if shape == "sorted" or e not in ("sse-merge", "sse-merge-1t", "py-merge")]
            runs = {e: [] for e in usable}
            checks = {}
            for round_number in range(args.repeats):
                order = usable[round_number % len(usable):] + usable[:round_number % len(usable)]
                for engine in order:
                    if engine in PYTHON_ENGINES and round_number >= args.python_repeats:
                        continue
                    out = out_dir / f"{shape}-{mode}-{engine}.csv"
                    result = run_once(engine, a, b, out, mode, args.duckdb_memory_limit, args.timeout)
                    runs[engine].append(result)
                    if "error" not in result and engine not in checks:
                        text_values = engine != "duckdb-typed" and engine not in PYTHON_ENGINES
                        if args.no_checksum or not text_values:
                            checks[engine] = (result["rows"], None)
                        else:
                            checks[engine] = checksum(out)
                    out.unlink(missing_ok=True)
                    shown = result.get("error") or f"{result['seconds']:.2f} s"
                    print(f"[{shape}/{mode}] round {round_number + 1}/{args.repeats} {engine}: {shown}",
                          file=sys.stderr)

            counts = {c[0] for c in checks.values()}
            sums = {c[1] for c in checks.values() if c[1] is not None}
            agree = len(counts) <= 1 and len(sums) <= 1
            base = [r["seconds"] for r in runs.get("duckdb", []) if "error" not in r]
            base_median = statistics.median(base) if base else None

            lines += [f"## {shape}, {mode}", "",
                      f"{SHAPES[shape]}. Input {size:,.0f} MB. "
                      f"Engines agree on the result: {'yes' if agree else 'NO'}"
                      f"{'' if args.no_checksum else ' (row count and checksum)'}.", "",
                      "| Engine | Median time | Fastest – slowest | Peak memory | Rows out | Time against duckdb |",
                      "|---|---|---|---|---|---|"]
            case = {"shape": shape, "mode": mode, "input_mb": round(size, 1), "agree": agree, "engines": {}}
            for engine in usable:
                good = [r for r in runs[engine] if "error" not in r]
                if not good:
                    lines.append(f"| {engine} | failed: {runs[engine][0]['error']} | | | | |")
                    case["engines"][engine] = {"error": runs[engine][0]["error"]}
                    continue
                seconds = [r["seconds"] for r in good]
                median = statistics.median(seconds)
                peak = max(r["peak"] for r in good) / 2 ** 20
                ratio = f"{median / base_median:.2f}x" if base_median else ""
                lines.append(f"| {engine} | {median:.2f} s | {min(seconds):.2f} – {max(seconds):.2f} s | "
                             f"{peak:,.0f} MB | {good[0]['rows']:,} | {ratio} |")
                case["engines"][engine] = {
                    "seconds": seconds, "median": median, "peak_mb": round(peak, 1), "rows": good[0]["rows"],
                    "threads": good[0]["threads"], "memory_kind": good[0]["memory_kind"],
                    "failed_runs": len(runs[engine]) - len(good),
                }
            lines.append("")
            report["cases"].append(case)

    kinds = {e["memory_kind"] for c in report["cases"] for e in c["engines"].values() if "memory_kind" in e}
    lines += ["## Notes", "",
              f"- Peak memory is: {'; '.join(sorted(kinds))}.",
              "- sse-index: file index join, any order. sse-merge: merge join, sorted files only.",
              "- py-index, py-memory, py-merge: the engine's pure-Python joins (file index, in-memory hash, "
              "merge), one thread, run as the File Compare app runs them; only their row count is compared.",
              "- duckdb: columns read as text. duckdb-unordered: the same with preserve_insertion_order off. "
              "duckdb-typed: DuckDB's own type detection; its output can format numbers differently, "
              "so only its row count is compared.",
              "- 'Time against duckdb' is the engine's median divided by the median of the `duckdb` row; "
              "below 1 is faster.",
              ""]

    stamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
    markdown = "\n".join(lines)
    (results_dir / f"bench-{stamp}.md").write_text(markdown, encoding="utf-8")
    (results_dir / f"bench-{stamp}.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except AttributeError:
        pass
    print(markdown)
    print(f"Saved to {results_dir / f'bench-{stamp}.md'}", file=sys.stderr)
    return 0 if all(c["agree"] for c in report["cases"]) else 1


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--child":
        child(*sys.argv[2:7], sys.argv[7] if len(sys.argv) > 7 else "")
        sys.exit(0)
    sys.exit(main())
