"""
File tables: delimited files registered with Engine.register_file().

A file table has one fixed reading of its content, shared by the Python
operators and the Rust extension, so a query gives the same rows whichever
of the two runs it:

- every value is text, exactly as it stands in the file;
- an empty cell is None (SQL NULL);
- a row shorter than the header is padded with None, a longer one is cut;
- blank lines are skipped.
"""

import csv
import os
from typing import Any, Dict, Iterator, List, Optional

from ..storage.file_index import detect_format, read_csv_header


def describe_file(path: str, delimiter: Optional[str] = None) -> Dict[str, Any]:
    """
    Check a delimited file and return what a query needs to know about it:
    {"path", "delimiter", "columns"}.
    """
    path = os.path.abspath(os.path.expanduser(str(path)))
    if not os.path.isfile(path):
        raise FileNotFoundError(f"File not found: {path}")
    if detect_format(path) != "csv":
        raise ValueError(
            f"register_file reads CSV and TSV files; {path} is JSONL. "
            "Register it with register() and a function that yields its rows."
        )
    if delimiter is not None and len(delimiter.encode("utf-8")) != 1:
        raise ValueError(f"The delimiter must be a single character, got {delimiter!r}")

    columns, delimiter, _ = read_csv_header(path, delimiter)
    if not columns or not any(columns):
        raise ValueError(f"No columns found in {path}. Is the first line a header?")
    if len(set(columns)) != len(columns):
        repeated = next(c for c in columns if columns.count(c) > 1)
        raise ValueError(f"{path} has two columns named '{repeated}'. Column names must be unique.")
    return {"path": path, "delimiter": delimiter, "columns": columns}


def read_rows(path: str, columns: List[str], delimiter: str) -> Iterator[Dict[str, Optional[str]]]:
    """Yield the rows of a file table as dictionaries, one at a time."""
    width = len(columns)
    with open(path, "r", encoding="utf-8-sig", errors="replace", newline="") as handle:
        reader = csv.reader(handle, delimiter=delimiter)
        next(reader, None)  # the header
        for values in reader:
            if not values:
                continue
            if len(values) < width:
                values = values + [""] * (width - len(values))
            yield {name: (value or None) for name, value in zip(columns, values)}


def sort_file(
    path: str,
    key: str,
    out_path: Optional[str] = None,
    delimiter: Optional[str] = None,
    threads: int = 0,
) -> Dict[str, Any]:
    """
    Write a copy of a CSV or TSV file sorted by one column, ready for a merge join.

    Rows are ordered by the key as text (the order the merge join compares
    in), and rows with the same key keep their order. With the Rust extension
    (sse_native) the file is memory-mapped and sorted on every core, holding
    only the keys in memory; without it, Python sorts the rows in memory.

    Args:
        path: The file to sort
        key: The column to sort by
        out_path: Where to write; next to the file, as name.sorted_by_<key>.ext, when omitted
        delimiter: Field separator; found from the header line when omitted
        threads: Threads for the Rust sort; 0 is every core

    Returns:
        {"path": the sorted file, "rows": rows written, "engine": "rust" or "python"}

    Example:
        from streaming_sql_engine import Engine, sort_file

        feed = sort_file("feed.csv", "barcode")["path"]
        engine.register("feed", source(feed), ordered_by="barcode")
    """
    file = describe_file(path, delimiter)
    if key not in file["columns"]:
        raise ValueError(f"Column '{key}' not found in {file['path']}. "
                         f"Available columns: {', '.join(file['columns'])}")
    if out_path is None:
        stem, extension = os.path.splitext(file["path"])
        safe = "".join(c if c.isalnum() or c in "-_" else "_" for c in key)
        out_path = f"{stem}.sorted_by_{safe}{extension}"
    out_path = os.path.abspath(os.path.expanduser(str(out_path)))
    if os.path.normcase(out_path) == os.path.normcase(file["path"]):
        raise ValueError("The sorted copy cannot replace the file being read. Choose another out_path.")

    try:
        import sse_native
        native = sse_native if hasattr(sse_native, "sort_file") else None
    except ImportError:
        native = None
    if native is not None:
        done = native.sort_file(file["path"], key, out_path, delimiter=file["delimiter"], threads=threads)
        return {"path": out_path, "rows": done["rows"], "engine": "rust"}

    position = file["columns"].index(key)
    with open(file["path"], "r", encoding="utf-8-sig", errors="replace", newline="") as handle:
        reader = csv.reader(handle, delimiter=file["delimiter"])
        header = next(reader)
        rows = [values for values in reader if values]
    rows.sort(key=lambda values: values[position] if position < len(values) else "")
    with open(out_path, "w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, delimiter=file["delimiter"])
        writer.writerow(header)
        writer.writerows(rows)
    return {"path": out_path, "rows": len(rows), "engine": "python"}
