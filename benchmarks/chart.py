"""
Draw a benchmark result (the JSON written by bench_vs_duckdb.py) as an SVG:
median time and peak memory per engine, for one data shape.

    python benchmarks/chart.py benchmarks/results/bench-XXXX.json docs/benchmark.svg --shape shuffled
"""

import argparse
import json
from html import escape

NAMES = {
    "py-index": "Python · file index",
    "py-memory": "Python · in-memory hash",
    "py-merge": "Python · merge",
    "sse-index": "Rust · file index",
    "sse-merge": "Rust · merge",
    "duckdb": "DuckDB",
    "duckdb-unordered": "DuckDB · unordered",
    "duckdb-typed": "DuckDB · typed columns",
}
BG, PANEL, LINE, TEXT, MUTED = "#0e121a", "#171c26", "#2a3242", "#e6eaf2", "#a3aec2"
OURS, OTHER = "#3fae7b", "#5d6980"  # this engine's Rust kernels, everything else
FONT = "'Segoe UI', system-ui, -apple-system, 'Helvetica Neue', Arial, sans-serif"


def _number(value: float, unit: str) -> str:
    if unit == "s":
        return f"{value:.1f} s" if value < 100 else f"{value:,.0f} s"
    return f"{value:,.0f} MB"


def _panel(x, y, width, title, rows, unit):
    """One horizontal bar panel; rows are (engine, value)."""
    label_w, value_w, row_h, bar_h = 178, 78, 30, 14
    track = width - label_w - value_w - 32
    top = max(v for _, v in rows)
    height = 52 + row_h * len(rows) + 10
    parts = [
        f'<rect x="{x}" y="{y}" width="{width}" height="{height}" rx="4" fill="{PANEL}" stroke="{LINE}"/>',
        f'<text x="{x + 16}" y="{y + 28}" fill="{TEXT}" font-size="14" font-weight="600">{escape(title)}</text>',
    ]
    for i, (engine, value) in enumerate(rows):
        cy = y + 52 + i * row_h
        ours = engine.startswith("sse")
        length = max(track * value / top, 2)
        parts += [
            f'<text x="{x + 16}" y="{cy + 12}" fill="{TEXT if ours else MUTED}" font-size="12.5"'
            f'{" font-weight=\"600\"" if ours else ""}>{escape(NAMES.get(engine, engine))}</text>',
            f'<rect x="{x + 16 + label_w}" y="{cy + 1}" width="{length:.1f}" height="{bar_h}" rx="2" '
            f'fill="{OURS if ours else OTHER}"><title>{escape(NAMES.get(engine, engine))}: '
            f'{_number(value, unit)}</title></rect>',
            f'<text x="{x + 16 + label_w + length + 8:.1f}" y="{cy + 12}" fill="{TEXT}" font-size="12.5" '
            f'font-variant-numeric="tabular-nums">{_number(value, unit)}</text>',
        ]
    return "\n".join(parts), height


def draw(report: dict, shape: str, mode: str = "matches") -> str:
    case = next(c for c in report["cases"] if c["shape"] == shape and c["mode"] == mode)
    engines = [(e, d) for e, d in case["engines"].items() if "median" in d and e in NAMES]
    rows_out = engines[0][1]["rows"]
    env = report["environment"]
    width, gap, pad = 980, 12, 16
    panel_w = (width - 2 * pad - gap) // 2
    left, height = _panel(pad, 74, panel_w, "Time (median, lower is better)",
                          [(e, d["median"]) for e, d in engines], "s")
    right, _ = _panel(pad + panel_w + gap, 74, panel_w, "Peak memory (lower is better)",
                      [(e, d["peak_mb"]) for e, d in engines], "MB")
    total = 74 + height + 44
    title = (f"Join two CSV files of {report['rows'] / 1e6:g} million rows on a key, "
             f"write {rows_out:,} rows as CSV")
    foot = (f"{case['input_mb']:,.0f} MB input, {shape} · {env['cores']} cores, {env['ram_gb']} GB RAM · "
            f"DuckDB {env['duckdb']}, Python {env['python']} · green: this project's Rust kernels")
    return f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {total}" width="{width}" height="{total}" font-family="{FONT}" role="img" aria-label="{escape(title)}">
<rect width="{width}" height="{total}" rx="6" fill="{BG}"/>
<text x="{pad}" y="34" fill="{TEXT}" font-size="17" font-weight="600">{escape(title)}</text>
<text x="{pad}" y="56" fill="{MUTED}" font-size="12.5">Each run in a fresh process, input files in the file cache. Every engine returns the same rows. Python joins: one run each.</text>
{left}
{right}
<text x="{pad}" y="{total - 16}" fill="{MUTED}" font-size="11.5">{escape(foot)}</text>
</svg>
'''


def main() -> None:
    parser = argparse.ArgumentParser(description="Draw a benchmark JSON as an SVG chart.")
    parser.add_argument("json")
    parser.add_argument("svg")
    parser.add_argument("--shape", default="shuffled")
    parser.add_argument("--mode", default="matches")
    args = parser.parse_args()
    with open(args.json, "r", encoding="utf-8") as f:
        report = json.load(f)
    with open(args.svg, "w", encoding="utf-8", newline="\n") as f:
        f.write(draw(report, args.shape, args.mode))


if __name__ == "__main__":
    main()
