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
