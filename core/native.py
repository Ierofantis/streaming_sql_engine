"""
Native execution: hand the scan, filter and join part of a query to the
Rust extension (sse_native) when every table in it is a file table.

The Rust side follows the Python operators rule for rule. Whatever it does
not cover stays in Python:

- a WHERE condition it cannot express is applied afterwards by the Python
  filter, on the rows Rust returns;
- a SELECT list with anything but plain columns is applied by the Python
  projection;
- a query whose joins it cannot run (or a machine without the extension)
  falls back to the Python operators altogether.

So the result is the same rows in the same order either way.
"""

from sqlglot import expressions as exp

from ..operators.base import FilterIterator, ProjectIterator

_COMPARISONS = {
    exp.EQ: "=",
    exp.NEQ: "!=",
    exp.LT: "<",
    exp.GT: ">",
    exp.LTE: "<=",
    exp.GTE: ">=",
}


class _Unsupported(Exception):
    """The expression has no native form; Python evaluates it."""


def load_extension():
    """The sse_native module if it is installed and can run queries, else None."""
    try:
        import sse_native
    except ImportError:
        return None
    return sse_native if hasattr(sse_native, "FileQuery") else None


def _conjuncts(expr):
    """Split a condition at its top-level ANDs."""
    if expr is None:
        return []
    if type(expr) is exp.And:
        return _conjuncts(expr.this) + _conjuncts(expr.expression)
    return [expr]


def _unparen(expr):
    while type(expr) is exp.Paren:
        expr = expr.this
    return expr


class _Compiler:
    """Turns sqlglot expressions into the nested tuples sse_native reads."""

    def __init__(self, aliases, files):
        self.aliases = aliases
        self.files = files
        self.depth = 0  # the last table the expression compiled so far mentions

    def column(self, expr):
        """(table number, column name) of a column reference."""
        if type(expr) is not exp.Column or expr.args.get("db") or expr.args.get("catalog"):
            raise _Unsupported
        alias, name = expr.table, expr.name
        if not alias or alias not in self.aliases:
            raise _Unsupported
        table = self.aliases.index(alias)
        if name not in self.files[table]["columns"]:
            raise _Unsupported
        self.depth = max(self.depth, table)
        return table, name

    @staticmethod
    def number(text, negative=False):
        """A number literal, read the way the Python evaluator reads it."""
        try:
            if "." in text or "e" in text.lower():
                value = float(text)
                return ("float", -value if negative else value)
            value = int(text)
            return ("int", str(-value if negative else value))
        except (ValueError, TypeError):
            raise _Unsupported from None

    def atom(self, expr):
        """A column or a literal."""
        expr = _unparen(expr)
        kind = type(expr)
        if kind is exp.Column:
            table, name = self.column(expr)
            return ("col", table, name)
        if kind is exp.Literal:
            if expr.is_string:
                return ("text", expr.this)
            return self.number(expr.this)
        if kind is exp.Neg:
            inner = _unparen(expr.this)
            if type(inner) is exp.Literal and not inner.is_string:
                return self.number(inner.this, negative=True)
        raise _Unsupported

    def condition(self, expr):
        kind = type(expr)
        if kind is exp.Paren:
            return self.condition(expr.this)
        if kind is exp.And:
            return ("and", self.condition(expr.this), self.condition(expr.expression))
        if kind is exp.Or:
            return ("or", self.condition(expr.this), self.condition(expr.expression))
        if kind is exp.Not:
            return ("not", self.condition(expr.this))
        if kind in _COMPARISONS:
            return ("cmp", _COMPARISONS[kind], self.atom(expr.this), self.atom(expr.expression))
        if kind is exp.Is:
            table, name = self.column(_unparen(expr.this))
            other = expr.expression
            if other is None or isinstance(other, exp.Null):
                return ("isnull", table, name)
            if isinstance(other, exp.Not) and isinstance(other.this, exp.Null):
                return ("not", ("isnull", table, name))
            raise _Unsupported
        if kind is exp.In:
            options = expr.expressions
            if not options or expr.args.get("query") or expr.args.get("unnest") or expr.args.get("field"):
                raise _Unsupported
            return ("in", self.atom(expr.this), [self.atom(option) for option in options])
        if kind is exp.Like:
            pattern = _unparen(expr.expression)
            if type(pattern) is not exp.Literal or not pattern.is_string:
                raise _Unsupported
            if not getattr(load_extension(), "HAS_LIKE", False):
                raise _Unsupported  # an older build of the extension
            table, name = self.column(_unparen(expr.this))
            test = ("like", table, name, pattern.this)
            return ("not", test) if expr.args.get("negate") else test
        return self.atom(expr)

    def projection(self, expr):
        """(output name, table number, column name) of a plain column in SELECT."""
        if isinstance(expr, exp.Alias):
            key, inner = expr.alias, expr.this
        elif isinstance(expr, exp.Column):
            key, inner = expr.name, expr
        else:
            raise _Unsupported
        table, name = self.column(inner)
        return (key, table, name)


def _batches(query):
    """Rows of a FileQuery, one at a time."""
    try:
        while True:
            batch = query.next_batch()
            if batch is None:
                return
            yield from batch
    finally:
        query.close()


def plan_native(plan, source_metadata):
    """
    Work out how the Rust extension would run the plan, without running it.

    Returns None when the plan has to run on the Python operators, else a
    dictionary with the arguments for FileQuery ("tables", "joins",
    "filters", "output"), the conditions left for Python ("leftover") and
    "finish_in_python".
    """
    names = [plan.root_table] + [join.table for join in plan.joins]
    aliases = [plan.root_alias or plan.root_table] + [join.alias or join.table for join in plan.joins]
    files = [(source_metadata.get(name) or {}).get("file") for name in names]
    if any(file is None for file in files):
        return None
    if len(set(names)) != len(names) or len(set(aliases)) != len(aliases):
        return None

    # Joins: the left key must come from a table already in hand, as the
    # Python join expects, and both key columns must exist.
    tables = [(files[0]["path"], files[0]["delimiter"], None)]
    joins = []
    merge = []
    sorted_by = [(source_metadata.get(name) or {}).get("ordered_by") for name in names]
    for number, join in enumerate(plan.joins, 1):
        if join.join_type not in ("INNER", "LEFT") or "." not in join.left_key:
            return None
        left_alias, left_column = join.left_key.split(".", 1)
        if left_alias not in aliases[:number]:
            return None
        left_table = aliases.index(left_alias)
        right_column = join.right_key.split(".", 1)[1] if "." in join.right_key else join.right_key
        if left_column not in files[left_table]["columns"] or right_column not in files[number]["columns"]:
            return None
        tables.append((files[number]["path"], files[number]["delimiter"], right_column))
        joins.append((left_table, left_column, join.join_type == "LEFT"))
        # Both files sorted by the join key, and the key comes from the first
        # table (whose order the rows keep): no index is needed.
        merge.append(left_table == 0 and sorted_by[0] is not None and sorted_by[0] == left_column
                     and sorted_by[number] is not None and sorted_by[number] == right_column)

    # WHERE: each AND-ed condition runs in Rust if it can, else in Python.
    filters, leftover = [], []
    for part in _conjuncts(plan.pushable_where_expr) + _conjuncts(plan.where_expr):
        compiler = _Compiler(aliases, files)
        try:
            spec = compiler.condition(part)
        except _Unsupported:
            leftover.append(part)
        else:
            filters.append((compiler.depth, spec))

    # SELECT: plain columns come straight from Rust.
    compiler = _Compiler(aliases, files)
    try:
        output = [compiler.projection(expr) for expr in plan.projections]
    except _Unsupported:
        output = None
    finish_in_python = bool(leftover) or output is None

    if finish_in_python:
        # Return joined rows the way the Python operators build them:
        # "alias.column" keys, limited to the columns the plan asks for.
        output = []
        for number, name in enumerate(names):
            wanted = plan.required_columns.get(name)
            for column in files[number]["columns"]:
                if not wanted or column in wanted:
                    output.append((f"{aliases[number]}.{column}", number, column))

    return {
        "tables": tables,
        "joins": joins,
        "merge": merge,
        "filters": filters,
        "output": output,
        "leftover": leftover,
        "finish_in_python": finish_in_python,
    }


def execute_native(plan, source_metadata, first_match_only=False, debug=False, threads=0):
    """
    Run the plan through the Rust extension.

    Returns (rows, how) where rows is an iterator of result dictionaries and
    how is "native" (Rust produced the final rows) or "native+python" (Python
    finished the filtering or the projection), or None when the plan has to
    run on the Python operators.
    """
    extension = load_extension()
    if extension is None:
        return None
    native = plan_native(plan, source_metadata)
    if native is None:
        return None
    joins, filters, leftover = native["joins"], native["filters"], native["leftover"]
    finish_in_python = native["finish_in_python"]

    options = {}
    if any(native["merge"]):
        if not hasattr(extension, "sort_file"):
            return None  # an older build of the extension: the Python merge join runs
        options["merge"] = native["merge"]
    query = extension.FileQuery(
        native["tables"],
        joins,
        filters,
        native["output"],
        first_match_only=first_match_only,
        omit_missing=finish_in_python,
        threads=threads,
        **options,
    )
    if debug:
        merged = getattr(query, "merge_joins", 0)
        print(f"  [NATIVE] Rust runs the scan and {len(joins)} join(s) on {query.threads} thread(s) "
              f"({merged} merge, {len(joins) - merged} hash); "
              f"{len(filters)} condition(s) in Rust, {len(leftover)} in Python")

    rows = _batches(query)
    if not finish_in_python:
        return rows, "native"
    if leftover:
        condition = leftover[0]
        for part in leftover[1:]:
            condition = exp.And(this=condition, expression=part)
        rows = FilterIterator(rows, condition, debug=debug)
    return ProjectIterator(rows, plan.projections, debug=debug), "native+python"
