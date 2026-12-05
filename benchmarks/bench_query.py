"""
Engine.query() over file tables: the Rust extension against the Python operators.

Both run the same SQL through the same Engine and hand every result row to
Python as a dictionary; the rows are counted and hashed, not stored. The only
difference is Engine(use_native=True) against Engine(use_native=False).

Method (the same as bench_vs_duckdb.py):
    - Every run is a fresh process, so peak memory belongs to that run alone.
    - The input files are read once beforehand, so every run finds them cached.
    - The two take turns; the median of the repeats is reported.
    - Both must return the same number of rows and the same checksum.

Usage:
    python benchmarks/bench_query.py --rows 5000000
    python benchmarks/bench_query.py --rows 200000 --repeats 5 --python-repeats 3

The input files are the "shuffled" pair of bench_vs_duckdb.py and are created
there on first use (benchmarks/data/).

Needs: psutil and the sse_native extension (native/, maturin develop --release).
"""

import argparse
import json
import statistics
import subprocess
import sys
import time
import zlib
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
if str(ROOT.parent) not in sys.path:
    sys.path.insert(0, str(ROOT.parent))
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

QUERIES = {
    "join": (
        "Join, every row returned",
        "SELECT a.id, a.name, a.price, b.price AS cost, b.qty FROM a JOIN b ON a.id = b.id",
    ),
    "join_filter": (
        "Join with a filter on each file",
        "SELECT a.id, a.name, b.qty, b.supplier FROM a JOIN b ON a.id = b.id "
        "WHERE a.price > 150 AND b.qty < 40",
    ),
    "only_a": (
        "Rows of A with no match in B",
        "SELECT a.id, a.name FROM a LEFT JOIN b ON a.id = b.id WHERE b.id IS NULL",
    ),
    "filter": (
        "One file, filter only",
        "SELECT a.id, a.name, a.price FROM a WHERE a.price >= 100 AND a.category != 'Audio'",
    ),
}


def child(native: bool, query: str, a: str, b: str) -> None:
    import importlib

    from bench_vs_duckdb import _peak_memory

    Engine = importlib.import_module(ROOT.name).Engine
    engine = Engine(use_native=native)
    engine.register_file("a", a)
    engine.register_file("b", b)

    started = time.perf_counter()
    rows = 0
    check = 0
    for row in engine.query(QUERIES[query][1]):
        rows += 1
        if rows % 64 == 0:  # hash a sample of the rows; hashing all would dominate the Rust runs
            check = zlib.crc32(repr(row).encode("utf-8"), check)
    elapsed = time.perf_counter() - started
    peak, kind = _peak_memory()
    print(json.dumps({"seconds": elapsed, "rows": rows, "check": check, "peak": peak,
                      "memory_kind": kind, "how": engine.last_execution}))


def run_once(native, query, a, b, timeout):
    command = [sys.executable, str(Path(__file__).resolve()), "--child",
               "rust" if native else "python", query, str(a), str(b)]
    done = subprocess.run(command, capture_output=True, text=True, timeout=timeout)
    if done.returncode != 0:
        raise RuntimeError(done.stderr.strip()[-2000:])
    return json.loads(done.stdout.strip().splitlines()[-1])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--repeats", type=int, default=3, help="runs of the Rust path per query")
    parser.add_argument("--python-repeats", type=int, default=1, help="runs of the Python path per query")
    parser.add_argument("--queries", default=",".join(QUERIES))
    parser.add_argument("--data-dir", default=str(HERE / "data"))
    parser.add_argument("--results-dir", default=str(HERE / "results"))
    parser.add_argument("--timeout", type=int, default=3600)
    parser.add_argument("--child", nargs=4, metavar=("ENGINE", "QUERY", "A", "B"), help=argparse.SUPPRESS)
    args = parser.parse_args()

    if args.child:
        engine, query, a, b = args.child
        child(engine == "rust", query, a, b)
        return 0

    from bench_vs_duckdb import environment, generate, warm

    a, b = generate("shuffled", args.rows, Path(args.data_dir))
    warm(a)
    warm(b)
    size = (a.stat().st_size + b.stat().st_size) / 2 ** 20
    env = environment()

    lines = [
        "# Engine.query() over file tables: Rust extension against Python operators",
        "",
        f"- Date: {datetime.now():%Y-%m-%d %H:%M}",
        f"- Machine: {env['processor']}, {env['cores']} cores, {env['ram_gb']} GB RAM, {env['platform']}",
        f"- Python {env['python']}, sse_native {env['sse_native']}",
        f"- Input: {args.rows:,} rows per file, {size:,.0f} MB in total, rows in different order in the two files",
        f"- Runs per query: Rust {args.repeats}, Python {args.python_repeats}; median shown",
        "- Every result row reaches Python as a dictionary",
        "",
        "| Query | Rows out | Python | Rust | Faster | Python memory | Rust memory |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    report = {"environment": env, "rows": args.rows, "queries": {}}
    failed = False

    for key in args.queries.split(","):
        title, sql = QUERIES[key]
        runs = {True: [], False: []}
        plan = [True] * args.repeats + [False] * args.python_repeats
        # Take turns: R P R P ... as far as the shorter list goes.
        order = []
        rust, python = args.repeats, args.python_repeats
        while rust or python:
            if rust:
                order.append(True)
                rust -= 1
            if python:
                order.append(False)
                python -= 1
        assert sorted(order) == sorted(plan)
        for native in order:
            result = run_once(native, key, a, b, args.timeout)
            runs[native].append(result)
            print(f"  {key:12} {'rust' if native else 'python':6} {result['seconds']:8.2f} s  "
                  f"{result['rows']:,} rows  {result['peak'] / 2 ** 20:,.0f} MB  ({result['how']})", flush=True)

        summary = {}
        for native, label in ((False, "python"), (True, "rust")):
            results = runs[native]
            if not results:
                continue
            summary[label] = {
                "median": statistics.median(r["seconds"] for r in results),
                "seconds": [round(r["seconds"], 3) for r in results],
                "peak_mb": round(max(r["peak"] for r in results) / 2 ** 20, 1),
                "rows": results[0]["rows"],
                "check": results[0]["check"],
                "how": results[0]["how"],
            }
        answers = {(s["rows"], s["check"]) for s in summary.values()}
        agree = len(answers) == 1
        failed |= not agree
        report["queries"][key] = {"title": title, "sql": sql, "agree": agree, **summary}

        python, rust = summary.get("python"), summary.get("rust")
        cell = lambda s, field, unit: f"{s[field]:,.2f} {unit}" if s and unit == "s" else (f"{s[field]:,.0f} {unit}" if s else "-")
        faster = f"{python['median'] / rust['median']:.0f}x" if python and rust else "-"
        rows_out = (rust or python)["rows"]
        lines.append(f"| {title} | {rows_out:,} | {cell(python, 'median', 's')} | {cell(rust, 'median', 's')} | "
                     f"{faster} | {cell(python, 'peak_mb', 'MB')} | {cell(rust, 'peak_mb', 'MB')} |"
                     + ("" if agree else " **results differ**"))

    lines += ["", "## Queries", ""]
    for key in args.queries.split(","):
        lines += [f"- **{QUERIES[key][0]}**: `{QUERIES[key][1]}`"]
    lines += [
        "",
        "Memory is " + ("peak private bytes (mapped file pages not counted)."
                        if sys.platform == "win32" else "the peak resident set (includes mapped file pages)."),
        "",
    ]

    results_dir = Path(args.results_dir)
    results_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    (results_dir / f"query-{stamp}.md").write_text("\n".join(lines), encoding="utf-8")
    (results_dir / f"query-{stamp}.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    print("\n".join(lines))
    print(f"\nWritten to {results_dir / f'query-{stamp}.md'}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
