"""
The app's backend: check a query against the registered tables, explain how
the engine will run it, and run it.

Everything goes through the library's own Engine, with the options the page
sets: how each table is registered (file table, plain source, sorted source,
file index) and the Engine flags (use_native, native_threads, use_polars,
first_match_only, debug).

Checking builds the engine's plan (no query rows are read) and adds what the
engine would otherwise pass over in silence: an unknown table or column, a
column without its table, a join written the wrong way round, an expression
the evaluator cannot compute.
"""

import contextlib
import csv
import itertools
import json
import os
import re
import threading
import time
from typing import Any, Dict, List, Optional

from sqlglot import expressions as exp

from .sources import iter_rows

TABLE_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
MAX_TABLES = 12
TICK_SECONDS = 0.2
SAMPLE_ROWS = 300      # rows sent to the page; the CSV has them all
LOG_LINES = 600        # debug lines sent to the page
SORT_CHECK_ROWS = 5000

# How a table is registered with the engine.
TABLE_MODES = ("file", "memory", "sorted", "index")
DEFAULT_OPTIONS = {"native": True, "threads": 0, "polars": False, "first_match_only": False, "debug": False}

JOIN_LABELS = {"merge": "merge join", "mmap": "MMAP join", "polars": "Polars join", "lookup": "lookup join"}

# What the engine's evaluator computes. Anything else in SELECT or WHERE
# raises there, and a WHERE that raises drops the row.
_EVALUATED = (
    exp.Column, exp.Identifier, exp.Literal, exp.Alias, exp.Paren, exp.Null,
    exp.EQ, exp.NEQ, exp.LT, exp.GT, exp.LTE, exp.GTE,
    exp.And, exp.Or, exp.Not, exp.Is, exp.In, exp.Like,
    exp.Add, exp.Sub, exp.Mul, exp.Div, exp.Mod, exp.Neg,
)
_NAMES = {
    "Escape": "ESCAPE", "ILike": "ILIKE", "Between": "BETWEEN", "Star": "SELECT *", "Case": "CASE",
    "Boolean": "TRUE and FALSE", "Distinct": "DISTINCT", "Cast": "CAST", "Subquery": "A subquery",
    "Anonymous": "A function call", "Concat": "CONCAT", "DPipe": "The || operator",
}


class QueryError(ValueError):
    """The query cannot run as written; the message says what to change."""


def options_of(raw: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """The engine options of a request, with defaults filled in."""
    options = dict(DEFAULT_OPTIONS)
    options.update({key: value for key, value in (raw or {}).items() if key in DEFAULT_OPTIONS})
    options["threads"] = max(0, min(int(options["threads"] or 0), 256))
    for flag in ("native", "polars", "first_match_only", "debug"):
        options[flag] = bool(options[flag])
    return options


def table_mode(table: Dict[str, Any]) -> str:
    """A JSONL file cannot be a file table; it is read as a plain source."""
    mode = table.get("mode") or "file"
    return "memory" if mode == "file" and table["format"] == "jsonl" else mode


def is_file_table(table: Dict[str, Any]) -> bool:
    """Registered with register_file, so the Rust path can read it."""
    return table["format"] != "jsonl" and table_mode(table) in ("file", "sorted")


def _source(table: Dict[str, Any]):
    """A function that returns the rows of a table, the way engine.register wants it."""
    if table["format"] == "jsonl":
        return lambda: iter_rows(table["data_path"])
    from ..core.files import describe_file, read_rows

    file = describe_file(table["data_path"], table.get("delimiter"))
    return lambda: read_rows(file["path"], file["columns"], file["delimiter"])


def make_engine(tables: List[Dict[str, Any]], options: Optional[Dict[str, Any]] = None):
    """An Engine set up as the page asks, with its tables registered."""
    from ..engine import Engine

    options = options_of(options)
    engine = Engine(debug=options["debug"], use_polars=options["polars"],
                    first_match_only=options["first_match_only"], use_native=options["native"])
    engine.native_threads = options["threads"]
    for table in tables:
        mode = table_mode(table)
        if mode == "file":
            engine.register_file(table["name"], table["data_path"], table.get("delimiter"))
        elif mode == "sorted" and is_file_table(table):
            engine.register_file(table["name"], table["data_path"], table.get("delimiter"),
                                 ordered_by=table["sorted_by"])
        elif mode == "sorted":
            engine.register(table["name"], _source(table), ordered_by=table["sorted_by"])
        elif mode == "index":
            engine.register(table["name"], _source(table), filename=table["data_path"])
        else:
            engine.register(table["name"], _source(table))
    return engine


_sorted_cache: Dict[tuple, Optional[str]] = {}


def _unsorted_reason(table: Dict[str, Any]) -> Optional[str]:
    """Why a table declared sorted is not; None when its first rows are in order."""
    column = table["sorted_by"]
    try:
        stamp = os.path.getmtime(table["data_path"])
    except OSError:
        stamp = 0
    key = (table["data_path"], column, stamp)
    if key not in _sorted_cache:
        reason, previous = None, None
        for number, row in enumerate(itertools.islice(_source(table)(), SORT_CHECK_ROWS), 1):
            value = row.get(column)
            text = "" if value is None else str(value)
            if previous is not None and text < previous:
                reason = (f"Table '{table['name']}' is not sorted by '{column}': row {number:,} has "
                          f"'{text}' after '{previous}'. A merge join on unsorted data returns wrong rows. "
                          f"Press \"Sort a copy by this column\" under the table (the library's sort_file), "
                          f"or read this table another way.")
                break
            previous = text
        _sorted_cache[key] = reason
    return _sorted_cache[key]


def _unsupported(node) -> str:
    kind = type(node).__name__
    return _NAMES.get(kind, f"{node.sql()!r} ({kind})")


def _threads(options: Dict[str, Any]) -> int:
    return options["threads"] or os.cpu_count() or 1


def check_query(sql: str, tables: List[Dict[str, Any]], options: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """
    Validate a query and say how the engine will run it.

    Returns {"columns", "how", "how_label", "steps", "code"}; raises
    QueryError with a message a person (or a language model) can act on.
    """
    from ..core.executor import choose_join, plan_aliases
    from ..core.native import load_extension, plan_native
    from ..core.parser import ParseError, parse_sql
    from ..core.planner import build_logical_plan
    from ..operators.base import ProjectIterator

    options = options_of(options)
    if not sql.strip():
        raise QueryError("Write a query first.")
    by_name = {table["name"]: table for table in tables}
    for table in tables:
        if table_mode(table) == "sorted":
            if table["format"] != "jsonl" and table.get("sorted_by") not in table["columns"]:
                raise QueryError(f"Choose the column that table '{table['name']}' is sorted by.")
            reason = _unsorted_reason(table)
            if reason:
                raise QueryError(reason)

    debugging = dict(options, debug=False)  # planning prints nothing
    engine = make_engine(tables, debugging)
    text = sql.strip().rstrip(";")
    try:
        ast = parse_sql(text)
        plan = build_logical_plan(ast, engine._sources.keys())
    except ParseError as error:
        message = str(error)
        cause = error.__cause__
        if message.startswith("Failed to parse SQL") and cause is not None:
            message = str(cause).splitlines()[0]
        raise QueryError(message) from None

    aliases = {plan.root_alias or plan.root_table: by_name[plan.root_table]}
    order = [plan.root_alias or plan.root_table]
    for join in plan.joins:
        alias = join.alias or join.table
        if alias in aliases:
            raise QueryError(f"The name '{alias}' is used for two tables. Give each table its own alias.")
        aliases[alias] = by_name[join.table]
        order.append(alias)

    def known(alias: str, column: str, where: str) -> None:
        if alias not in aliases:
            raise QueryError(f"{where}: there is no table or alias '{alias}' in this query. "
                             f"Use one of: {', '.join(order)}.")
        table = aliases[alias]
        if table["format"] != "jsonl" and column not in table["columns"]:
            raise QueryError(f"{where}: table '{alias}' has no column '{column}'. "
                             f"Its columns are: {', '.join(table['columns'])}.")

    # Joins: earlier table on the left of "=", the joined table on the right.
    for number, join in enumerate(plan.joins, 1):
        left_alias, left_column = join.left_key.split(".", 1)
        right_alias, right_column = join.right_key.split(".", 1)
        clause = f"JOIN {join.table}"
        known(left_alias, left_column, clause)
        known(right_alias, right_column, clause)
        if right_alias != order[number] or left_alias not in order[:number]:
            raise QueryError(
                f"{clause}: write the condition as earlier_table.column = {order[number]}.column, "
                f"with the table being joined on the right of the '='."
            )

    # Every expression the engine will evaluate.
    for node in ast.find_all(exp.Star):
        first = by_name[plan.root_table]["columns"][:2]
        example = ", ".join(f"{order[0]}.{column}" for column in first)
        raise QueryError(f"SELECT * is not supported. List the columns, each with its table: {example}.")
    clauses = [("SELECT", expression) for expression in ast.expressions]
    where = ast.args.get("where")
    if where is not None:
        clauses.append(("WHERE", where.this))
    for clause, expression in clauses:
        for node in expression.walk():
            if not isinstance(node, _EVALUATED):
                raise QueryError(f"{clause}: {_unsupported(node)} is not supported by the engine.")
            if isinstance(node, exp.Column):
                if not node.table:
                    raise QueryError(f"{clause}: column '{node.name}' needs its table in front, "
                                     f"for example {order[0]}.{node.name}.")
                known(node.table, node.name, clause)

    columns: List[str] = []
    for expression in plan.projections:
        name = ProjectIterator._compile(expression)[0]
        if name not in columns:
            columns.append(name)

    # ------------------------------------------------------- how it will run
    steps: List[Dict[str, str]] = []
    native = None
    extension = load_extension() is not None
    if options["native"] and not options["polars"] and extension:
        native = plan_native(plan, engine._source_metadata)

    def pruned(name: str) -> str:
        table = by_name[name]
        needed = plan.required_columns.get(name)
        if not needed or table["format"] == "jsonl":
            return ""
        return f" Column pruning: {len(needed)} of its {len(table['columns'])} columns are kept."

    if native is not None:
        how = "native+python" if native["finish_in_python"] else "native"
        threads = _threads(options)
        merges = native["merge"]
        how_label = ("Rust merge join" if merges and all(merges)
                     else "Rust hash join" if merges and not any(merges)
                     else "Rust" if not merges else "Rust merge and hash joins")
        how_label += f" · {threads} {'thread' if threads == 1 else 'threads'}"
        if native["finish_in_python"]:
            how_label += ", finished in Python"
        steps.append({"title": f"Scan {plan.root_table} in Rust",
                      "text": f"The file is cut into 1 MB ranges and {threads} "
                              f"{'thread reads' if threads == 1 else 'threads read'} them at once. "
                              f"Rows come out in file order.{pruned(plan.root_table)}"})
        for join, merged in zip(plan.joins, merges):
            kind = "LEFT JOIN" if join.join_type == "LEFT" else "JOIN"
            right_column = join.right_key.split(".", 1)[1]
            left_alias, left_column = join.left_key.split(".", 1)
            left_table = plan_aliases(plan)[left_alias]
            if merged:
                detail = (f"Merge join in Rust: {left_table} and {join.table} are both sorted by their join "
                          f"columns, so nothing is indexed. Each thread finds where its range of {left_table} "
                          f"starts in {join.table} with a binary search and walks the two files side by side. "
                          "Memory stays flat.")
            else:
                detail = (f"Hash join in Rust: before the first row, Rust reads {join.table} once and builds a "
                          f"hash index on {right_column}. Each row then looks its key up in that index.")
                if by_name[join.table].get("mode") == "sorted":
                    detail += (f" {join.table} is declared sorted, but a merge join also needs {plan.root_table}, "
                               f"the first table, sorted by the column it is joined on.")
            steps.append({"title": f"{kind} {join.table} in Rust",
                          "text": detail
                                  + (" A row without a match is kept, with NULL for this table's columns."
                                     if join.join_type == "LEFT" else "")
                                  + (" First match only: a key that appears several times gives one row."
                                     if options["first_match_only"] else "")
                                  + pruned(join.table)})
        if where is not None:
            left = len(native["leftover"])
            done = len(native["filters"])
            steps.append({"title": "WHERE",
                          "text": (("The condition is" if done == 1 else f"All {done} conditions are") + " tested in Rust, "
                                   "as soon as the tables it needs are joined." if not left else
                                   f"{done} {'condition is' if done == 1 else 'conditions are'} tested in Rust; "
                                   f"{left} that Rust cannot compute {'is' if left == 1 else 'are'} tested in Python "
                                   "on the rows Rust returns.")})
        steps.append({"title": "SELECT",
                      "text": "Rust builds the result rows and hands them to Python in batches."
                              if not native["finish_in_python"] else
                              "Rust returns the columns the query needs and Python computes the SELECT list."})
    else:
        how = "python"
        kinds = [choose_join(join, engine._source_metadata, options["polars"], plan_aliases(plan))
                 for join in plan.joins]
        used = list(dict.fromkeys(JOIN_LABELS[kind] for kind in kinds))
        how_label = "Python · " + (", ".join(used) if used else "scan")
        if options["native"]:
            others = [table["name"] for table in tables
                      if table["name"] in engine._sources and not is_file_table(table)
                      and table["name"] in [plan.root_table] + [join.table for join in plan.joins]]
            reason = ("Polars is on, and the Polars path replaces the Rust path." if options["polars"]
                      else "The Rust extension (sse_native) is not installed." if not extension
                      else f"{', '.join(others)} {'is' if len(others) == 1 else 'are'} not read as a file table; "
                           "Rust needs every table of the query to be one." if others
                      else "This query's shape needs the Python operators.")
            steps.append({"title": "Why not Rust", "text": reason})
        steps.append({"title": f"Scan {plan.root_table}",
                      "text": f"Python reads the file row by row, one dictionary per row.{pruned(plan.root_table)}"})
        for join, kind in zip(plan.joins, kinds):
            name = "LEFT JOIN" if join.join_type == "LEFT" else "JOIN"
            left_table = plan_aliases(plan)[join.left_key.split(".", 1)[0]]
            right_column = join.right_key.split(".", 1)[1]
            if kind == "merge":
                detail = (f"Merge join: {left_table} and {join.table} are both declared sorted by their join "
                          "columns, so the engine walks the two files side by side. Nothing is indexed and "
                          "memory stays flat, whatever the size of the files.")
            elif kind == "mmap":
                detail = (f"MMAP join (file index): the engine indexes {join.table} by {right_column}, keeping only key "
                          "hashes and byte offsets in memory, and reads each matching row from disk when a key "
                          "is found. Low memory, more work per match.")
            elif kind == "polars":
                detail = (f"Polars join: {join.table} is loaded into a Polars DataFrame and the left rows are "
                          "joined to it in batches of 10,000. If the table has fewer than 10,000 rows the engine "
                          "uses the lookup join instead.")
            else:
                detail = (f"Lookup join: {join.table} is loaded into a Python dictionary keyed by {right_column}, "
                          "then every left row looks its key up. Fast per row; memory grows with the table.")
            if kind in ("lookup", "polars") and by_name[join.table].get("mode") == "sorted" and not options["polars"]:
                detail += (f" {join.table} is declared sorted, but a merge join also needs {plan.root_table}, "
                           f"the first table, sorted by the column it is joined on.")
            if kind == "polars" and (by_name[join.table].get("mode") in ("sorted", "index")):
                detail += " Polars takes priority over the merge and file index joins."
            if options["first_match_only"] and kind in ("lookup", "polars", "merge"):
                detail += " First match only: a key that appears several times gives one row."
            elif options["first_match_only"]:
                detail += " First match only does not apply to this join."
            steps.append({"title": f"{name} {join.table}", "text": detail + pruned(join.table)})
        if where is not None:
            detail = "Every joined row is tested by the Python evaluator."
            if plan.pushable_where_expr is not None:
                detail += (f" The part that touches only {plan.root_table} could be pushed down to a source that "
                           "accepts filters (a database or an API registered with dynamic_where). Files do not, "
                           "so the engine tests it here.")
            if options["polars"]:
                detail += " Polars filtering is skipped because the conditions name their tables."
            steps.append({"title": "WHERE", "text": detail})
        steps.append({"title": "SELECT",
                      "text": "Polars builds the result columns in batches of 10,000 rows."
                              if options["polars"] else "Python builds each result row from the SELECT list."})

    return {"columns": columns, "how": how, "how_label": how_label, "steps": steps,
            "code": python_code(text, tables, options, [plan.root_table] + [join.table for join in plan.joins])}


def python_code(sql: str, tables: List[Dict[str, Any]], options: Dict[str, Any], used: List[str]) -> str:
    """The Python that runs the same query with the library, outside the app."""
    flags = []
    if options["debug"]:
        flags.append("debug=True")
    if options["polars"]:
        flags.append("use_polars=True")
    if options["first_match_only"]:
        flags.append("first_match_only=True")
    if not options["native"]:
        flags.append("use_native=False")
    tables = [table for table in tables if table["name"] in used]
    modes = {table["name"]: table_mode(table) for table in tables}
    plain = [table for table in tables if not is_file_table(table)]
    lines = ["from streaming_sql_engine import Engine"]
    if any(table["format"] != "jsonl" for table in plain):
        lines += ["from streaming_sql_engine.core.files import describe_file, read_rows"]
    if any(table["format"] == "jsonl" for table in plain):
        lines += ["import json"]
    lines.append("")
    if any(table["format"] != "jsonl" for table in plain):
        lines += ["def csv_rows(path):",
                  '    """A source function: every call starts reading the file again."""',
                  "    file = describe_file(path)",
                  '    return lambda: read_rows(file["path"], file["columns"], file["delimiter"])',
                  ""]
    if any(table["format"] == "jsonl" for table in plain):
        lines += ["def jsonl_rows(path):",
                  "    def rows():",
                  '        with open(path, encoding="utf-8") as lines:',
                  "            for line in lines:",
                  "                if line.strip():",
                  "                    yield json.loads(line)",
                  "    return rows",
                  ""]
    lines.append(f"engine = Engine({', '.join(flags)})")
    if options["native"] and options["threads"]:
        lines.append(f"engine.native_threads = {options['threads']}")
    for table in tables:
        path = table["data_path"]
        raw = "\\" in path and '"' not in path and not path.endswith("\\")
        path = f'r"{path}"' if raw else json.dumps(path, ensure_ascii=False)
        name = json.dumps(table["name"])
        mode = modes[table["name"]]
        if is_file_table(table):
            extra = f", ordered_by={json.dumps(table['sorted_by'])}" if mode == "sorted" else ""
            if table["format"] == "excel":
                book = table["path"]
                raw = "\\" in book and '"' not in book and not book.endswith("\\")
                path = f'r"{book}"' if raw else json.dumps(book, ensure_ascii=False)
                if table.get("sheet"):
                    extra += f", sheet={json.dumps(table['sheet'], ensure_ascii=False)}"
            lines.append(f"engine.register_file({name}, {path}{extra})")
            continue
        if table["format"] == "excel":
            lines.append(f"# {table['name']}: a sheet of the Excel file, written as CSV by excel_to_csv()")
        source = f"{'jsonl_rows' if table['format'] == 'jsonl' else 'csv_rows'}({path})"
        extra = (f", ordered_by={json.dumps(table['sorted_by'])}" if mode == "sorted"
                 else f", filename={path}" if mode == "index" else "")
        lines.append(f"engine.register({name}, {source}{extra})")
    lines += ["", 'for row in engine.query("""', *sql.splitlines(), '"""):', "    print(row)"]
    if not options["debug"]:
        lines += ["", "print(engine.last_execution)  # native, native+python or python"]
    return "\n".join(lines)


def _cell(value: Any) -> Any:
    if value is None or isinstance(value, (int, float, bool)):
        return value
    text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
    return text if len(text) <= 160 else text[:160] + "…"


class _Log:
    """Collects what the engine prints in debug mode, line by line."""

    def __init__(self):
        self.lines: List[str] = []
        self.sent = 0
        self.dropped = 0
        self._rest = ""

    def write(self, text: str) -> int:
        *whole, self._rest = (self._rest + text).split("\n")
        for line in whole:
            if len(self.lines) < LOG_LINES:
                self.lines.append(line[:400])
            else:
                self.dropped += 1
        return len(text)

    def flush(self) -> None:
        pass

    def take(self) -> List[str]:
        fresh = self.lines[self.sent:]
        self.sent = len(self.lines)
        return fresh


def run_query(spec: Dict[str, Any], emit) -> None:
    """Run one query in this process and report progress as messages."""
    import psutil

    process = psutil.Process()
    columns: List[str] = spec["columns"]
    options = options_of(spec.get("options"))
    state = {"phase": "preparing", "out": 0, "peak": 0, "rows": [], "sampled": 0, "how": None, "done": False}
    lock = threading.Lock()
    log = _Log()
    report = emit

    def emit(message: Dict[str, Any]) -> None:
        with lock:  # the ticker thread and the query thread both report
            report(message)

    started = time.perf_counter()

    def memory() -> int:
        """Private memory of this process; the file cache is left out."""
        info = process.memory_info()
        if hasattr(info, "private"):  # Windows
            current = info.private
            state["peak"] = max(state["peak"], getattr(info, "peak_pagefile", 0) or current)
        else:
            current = info.rss - getattr(info, "shared", 0)
            state["peak"] = max(state["peak"], current)
        return current

    def how_label() -> Optional[str]:
        if state["how"] is None:
            return None
        if state["how"] == "python" and spec.get("how") != "python":
            return "Python operators"  # the engine fell back
        return spec.get("how_label")

    def tick() -> None:
        rows, state["rows"] = state["rows"], []
        emit({
            "type": "tick",
            "phase": state["phase"],
            "elapsed": round(time.perf_counter() - started, 3),
            "out": state["out"],
            "rss": memory(),
            "peak": state["peak"],
            "how": state["how"],
            "how_label": how_label(),
            "rows": rows,
            "log": log.take(),
        })

    def ticker() -> None:
        while not state["done"]:
            time.sleep(TICK_SECONDS)
            if not state["done"]:
                tick()

    engine = make_engine(spec["tables"], options)
    emit({
        "type": "start",
        "kind": "sql",
        "sql": spec["sql"],
        "columns": columns,
        "strategy_label": spec.get("how_label") or "SQL engine",
        "baseline": memory(),
    })
    heartbeat = threading.Thread(target=ticker, daemon=True)
    heartbeat.start()

    try:
        with contextlib.redirect_stdout(log):
            # query() builds the indexes of the joined tables before it returns.
            results = engine.query(spec["sql"].strip().rstrip(";"))
            state["how"] = engine.last_execution
            state["phase"] = "returning"
            prepared = round(time.perf_counter() - started, 3)

            with open(spec["output"], "w", newline="", encoding="utf-8") as out_file:
                writer = csv.writer(out_file)
                writer.writerow(columns)
                for row in results:
                    values = [row.get(column) for column in columns]
                    writer.writerow(["" if value is None else value for value in values])
                    state["out"] += 1
                    if state["sampled"] < SAMPLE_ROWS:
                        state["sampled"] += 1
                        state["rows"].append({"v": [_cell(value) for value in values]})
    finally:
        state["done"] = True
        heartbeat.join()

    if log.dropped:
        log.lines.append(f"… {log.dropped:,} more lines not shown")
    state["phase"] = "done"
    tick()
    emit({
        "type": "done",
        "elapsed": round(time.perf_counter() - started, 3),
        "prepared": prepared,
        "out": state["out"],
        "peak": state["peak"],
        "how": state["how"],
        "how_label": how_label(),
    })
