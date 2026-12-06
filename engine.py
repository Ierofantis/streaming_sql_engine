"""
Main Engine class - public API for the streaming SQL engine.
"""

from typing import Any
from .core.parser import parse_sql
from .core.planner import build_logical_plan
from .core.executor import execute_plan


class Engine:
    """
    Main interface for the streaming SQL execution engine.

    Usage:
        engine = Engine(debug=True)  # Enable debug mode
        engine.register("users", lambda: iter([{"id": 1, "name": "Alice"}]))
        results = engine.query("SELECT users.name FROM users WHERE users.id = 1")
        for row in results:
            print(row)

    CSV and TSV files can be registered by path. A query over such tables
    alone runs in the Rust extension when it is installed:
        engine.register_file("orders", "orders.csv")
        engine.register_file("stock", "stock.csv")
        engine.query("SELECT o.sku, s.qty FROM orders o JOIN stock s ON o.sku = s.sku")
    """

    def __init__(self, debug=False, use_polars=False, first_match_only=False, use_native=True):
        """
        Initialize a new engine instance.

        Args:
            debug: If True, enables verbose logging of execution stages
            use_polars: If True, uses Polars for optimizations when available (default: False)
            first_match_only: If True, only returns first match per left key in joins (prevents cartesian products from duplicates)
            use_native: If True (default), queries over file tables run in the Rust
                       extension when it is installed. False keeps them in Python.
        """
        self._sources = {}
        self._source_metadata = {}
        self.debug = debug
        self.use_polars = use_polars
        self.first_match_only = first_match_only
        self.use_native = use_native
        self.native_threads = 0  # 0 = every core
        # How the last query ran: "native", "native+python" or "python"
        self.last_execution = None

    @staticmethod
    def native_available():
        """True if the Rust extension that runs queries over file tables is installed."""
        from .core.native import load_extension
        return load_extension() is not None

    def register(
        self,
        table_name,
        source_fn,
        ordered_by=None,
        filename=None,
        on_index_progress=None
    ):
        """
        Register a table source.

        Args:
            table_name: Name of the table as used in SQL queries
            source_fn: Function that returns an iterator of row dictionaries.
                      If the function accepts `dynamic_where` and/or `dynamic_columns` parameters,
                      optimizations (filter pushdown and column pruning) will be applied automatically.
            ordered_by: Optional column name if the source is sorted by this column
                       (enables merge joins)
            filename: Optional path to the CSV, TSV or JSONL file behind the source.
                     Enables the file-index join: only key hashes and byte offsets
                     are held in memory and rows are read from disk on demand.
            on_index_progress: Optional callback(rows_indexed, bytes_done, bytes_total)
                     called while the file index is built

        Example:
            # Simple source (no optimizations)
            def simple_source():
                return iter([{"id": 1, "name": "Alice"}])
            engine.register("users", simple_source)

            # Optimized source (with protocol)
            def optimized_source(dynamic_where=None, dynamic_columns=None):
                # Build query with optimizations
                query = build_query(dynamic_where, dynamic_columns)
                for row in execute(query):
                    yield row
            engine.register("products", optimized_source)
            # Optimizations apply automatically!
        """
        if not callable(source_fn):
            raise ValueError(f"source_fn must be callable, got {type(source_fn)}")

        self._sources[table_name] = source_fn
        self._source_metadata[table_name] = {
            "ordered_by": ordered_by,
            "filename": filename,  # Enable file-index joins
            "on_index_progress": on_index_progress
        }

    def register_file(self, table_name, path, delimiter=None, ordered_by=None, sheet=None):
        """
        Register a CSV or TSV file, or a sheet of an Excel workbook, as a table.

        An Excel sheet (.xlsx, .xlsm, and with the Rust extension .xlsb, .xls
        and .ods) is written out once as CSV, in Rust when the extension is
        installed, and the query then reads that CSV like any other file
        table. The copy is reused until the workbook changes.

        The first line is the header. Every value is text, as it stands in
        the file, and an empty cell is None (NULL): compare with a number
        (WHERE t.price > 10) and the cell is read as a number for that
        comparison.

        When every table of a query is a file table and the Rust extension
        (sse_native) is installed, Rust reads the files, filters and joins on
        every core and hands the rows over in batches. Otherwise the same
        query runs on the Python operators and returns the same rows.

        Args:
            table_name: Name of the table as used in SQL queries
            path: Path to the file
            delimiter: Field separator; found from the header line when omitted
            ordered_by: Optional column the file is sorted by, as text. A join
                between the first table of a query and another table, both
                sorted by their join columns, then runs as a merge join: no
                index is built, so memory stays flat. sort_file() writes a
                sorted copy of a file.
            sheet: For an Excel workbook, the sheet name or its position
                counting from 0; the first sheet when omitted
        """
        from .core.files import describe_file, read_rows

        file = describe_file(path, delimiter, sheet)
        if ordered_by is not None and ordered_by not in file["columns"]:
            raise ValueError(f"Column '{ordered_by}' not found in {file.get('source', file['path'])}. "
                             f"Available columns: {', '.join(file['columns'])}")

        def source_fn():
            return read_rows(file["path"], file["columns"], file["delimiter"])

        self._sources[table_name] = source_fn
        self._source_metadata[table_name] = {
            "ordered_by": ordered_by,
            "filename": None,
            "on_index_progress": None,
            "file": file,
        }

    def query(self, sql):
        """
        Execute a SQL query and return a generator of result rows.

        Args:
            sql: SQL query string

        Returns:
            Generator yielding dictionaries representing result rows

        Raises:
            ValueError: If query contains unsupported constructs
            KeyError: If referenced table is not registered
        """
        if self.debug:
            print("=" * 60)
            print("STREAMING SQL ENGINE - DEBUG MODE")
            print("=" * 60)
            print(f"\n[1/3] PARSING SQL QUERY...")
            print(f"Query:\n{sql}\n")

        # Parse SQL into AST
        ast = parse_sql(sql)

        if self.debug:
            print(f"✓ SQL parsed successfully")
            print(f"\n[2/3] BUILDING LOGICAL PLAN...")

        # Build logical plan
        logical_plan = build_logical_plan(ast, self._sources.keys())

        if self.debug:
            print(f"✓ Logical plan built:")
            print(f"  - Root table: {logical_plan.root_table} (alias: {logical_plan.root_alias})")
            print(f"  - Joins: {len(logical_plan.joins)}")
            for i, join in enumerate(logical_plan.joins, 1):
                print(f"    {i}. {join.join_type} JOIN {join.table} ON {join.left_key} = {join.right_key}")
            print(f"  - WHERE clause: {'Yes' if logical_plan.where_expr else 'No'}")
            print(f"  - Projections: {len(logical_plan.projections)}")
            print(f"\n[3/3] EXECUTING QUERY...")
            print(f"Building execution pipeline...\n")

        # File tables: let the Rust extension run what it can
        if self.use_native and not self.use_polars:
            from .core.native import execute_native
            native = execute_native(
                logical_plan,
                self._source_metadata,
                first_match_only=self.first_match_only,
                debug=self.debug,
                threads=self.native_threads,
            )
            if native is not None:
                rows, self.last_execution = native
                return rows

        # Execute plan
        self.last_execution = "python"
        return execute_plan(logical_plan, self._sources, self._source_metadata, debug=self.debug, use_polars=self.use_polars, first_match_only=self.first_match_only)
