"""
File tables: delimited files and Excel sheets registered with Engine.register_file().

A file table has one fixed reading of its content, shared by the Python
operators and the Rust extension, so a query gives the same rows whichever
of the two runs it:

- every value is text, exactly as it stands in the file;
- an empty cell is None (SQL NULL);
- a row shorter than the header is padded with None, a longer one is cut;
- blank lines are skipped.

An Excel sheet becomes a file table by being written out once as CSV
(excel_to_csv), so everything above holds for it too.
"""

import csv
import datetime
import hashlib
import os
import tempfile
from decimal import Decimal
from typing import Any, Dict, Iterator, List, Optional, Union

from ..storage.file_index import detect_format, read_csv_header


EXCEL_EXTENSIONS = (".xlsx", ".xlsm", ".xlsb", ".xls", ".ods")


def is_excel(path: str) -> bool:
    return os.path.splitext(str(path))[1].lower() in EXCEL_EXTENSIONS


def _native_excel():
    """The Rust extension, when it is installed and can read workbooks."""
    try:
        import sse_native
    except ImportError:
        return None
    return sse_native if hasattr(sse_native, "excel_to_csv") else None


def _openpyxl(path: str):
    if os.path.splitext(path)[1].lower() not in (".xlsx", ".xlsm"):
        raise ValueError(
            f"Reading {os.path.splitext(path)[1]} files needs the Rust extension (sse_native). "
            "Without it, save the workbook as .xlsx."
        )
    try:
        import openpyxl
    except ImportError as error:
        raise ValueError(
            "Reading Excel files needs the Rust extension (sse_native) or the openpyxl package: "
            "pip install openpyxl"
        ) from error
    return openpyxl.load_workbook(path, read_only=True, data_only=True)


def _cell_text(value: Any) -> str:
    """The text of one cell; the Rust reader writes the same text."""
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        text = format(Decimal(repr(value)), "f")
        return text.rstrip("0").rstrip(".") if "." in text else text
    if isinstance(value, datetime.datetime):
        time = value.strftime("%H:%M:%S")
        return value.strftime("%Y-%m-%d") if time == "00:00:00" else f"{value.strftime('%Y-%m-%d')} {time}"
    if isinstance(value, datetime.date):
        return value.isoformat()
    if isinstance(value, datetime.time):
        return value.strftime("%H:%M:%S")
    if isinstance(value, datetime.timedelta):
        seconds = int(value.total_seconds())
        sign, seconds = ("-" if seconds < 0 else ""), abs(seconds)
        return f"{sign}{seconds // 3600}:{seconds // 60 % 60:02d}:{seconds % 60:02d}"
    return str(value)


def excel_sheets(path: str) -> List[str]:
    """The names of the sheets of a workbook, in order."""
    path = os.path.abspath(os.path.expanduser(str(path)))
    if not os.path.isfile(path):
        raise FileNotFoundError(f"File not found: {path}")
    native = _native_excel()
    if native is not None:
        return list(native.excel_sheets(path))
    workbook = _openpyxl(path)
    try:
        return list(workbook.sheetnames)
    finally:
        workbook.close()


def _cache_dir() -> str:
    folder = os.environ.get("SSE_CACHE_DIR") or os.path.join(tempfile.gettempdir(), "streaming_sql_engine", "excel")
    os.makedirs(folder, exist_ok=True)
    return folder


def excel_to_csv(
    path: str,
    out_path: Optional[str] = None,
    sheet: Union[str, int, None] = None,
) -> Dict[str, Any]:
    """
    Write one sheet of an Excel workbook as a CSV file.

    The first row that is not empty is the header and its width is the width
    of the table; rows that are empty across that width are left out. Whole
    numbers are written without a decimal point, dates as 2024-01-31 (with
    the time when there is one), booleans as TRUE / FALSE, and a formula as
    the value Excel last calculated for it.

    With the Rust extension (sse_native) the workbook is read in Rust, which
    also reads .xlsb, .xls and .ods; without it openpyxl reads .xlsx and .xlsm.

    Args:
        path: The workbook
        out_path: Where to write the CSV. When omitted, the CSV goes to a
            cache folder (SSE_CACHE_DIR, or the system's temporary folder)
            and is reused until the workbook changes.
        sheet: Sheet name, or its position counting from 0; the first sheet when omitted

    Returns:
        {"path": the CSV, "sheet": the sheet read, "rows": rows written
         (None when a cached CSV was reused), "engine": "rust", "python" or "cache"}
    """
    path = os.path.abspath(os.path.expanduser(str(path)))
    if not os.path.isfile(path):
        raise FileNotFoundError(f"File not found: {path}")
    if not is_excel(path):
        raise ValueError(f"{path} is not an Excel workbook ({', '.join(EXCEL_EXTENSIONS)}).")

    names = excel_sheets(path)
    if not names:
        raise ValueError(f"{path} has no sheets.")
    if sheet is None:
        name = names[0]
    elif isinstance(sheet, int) and not isinstance(sheet, bool):
        if not 0 <= sheet < len(names):
            raise ValueError(f"{path} has {len(names)} sheet(s); there is no sheet {sheet}.")
        name = names[sheet]
    elif sheet in names:
        name = sheet
    else:
        raise ValueError(f"Sheet '{sheet}' not found in {path}. Sheets: {', '.join(names)}")

    cached = out_path is None
    if cached:
        stat = os.stat(path)
        digest = hashlib.sha1(f"{path}|{stat.st_size}|{stat.st_mtime_ns}|{name}".encode("utf-8")).hexdigest()[:16]
        stem = os.path.splitext(os.path.basename(path))[0]
        out_path = os.path.join(_cache_dir(), f"{stem}-{digest}.csv")
        if os.path.isfile(out_path):
            return {"path": out_path, "sheet": name, "rows": None, "engine": "cache"}
    else:
        out_path = os.path.abspath(os.path.expanduser(str(out_path)))

    partial = out_path + ".part"
    try:
        native = _native_excel()
        if native is not None:
            rows = native.excel_to_csv(path, partial, name)["rows"]
            engine = "rust"
        else:
            rows = _excel_to_csv_python(path, partial, name)
            engine = "python"
        os.replace(partial, out_path)
    finally:
        if os.path.exists(partial):
            os.remove(partial)
    return {"path": out_path, "sheet": name, "rows": rows, "engine": engine}


def _excel_to_csv_python(path: str, out_path: str, sheet: str) -> int:
    workbook = _openpyxl(path)
    try:
        width = 0
        rows = 0
        with open(out_path, "w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle)
            for cells in workbook[sheet].iter_rows(values_only=True):
                values = [_cell_text(cell) for cell in cells]
                if width == 0:
                    while values and not values[-1]:
                        values.pop()
                    if values:
                        width = len(values)
                        writer.writerow(values)
                    continue
                values = values[:width]
                if not any(values):
                    continue
                writer.writerow(values + [""] * (width - len(values)))
                rows += 1
        if width == 0:
            raise ValueError(f"Sheet '{sheet}' of {path} is empty")
        return rows
    finally:
        workbook.close()


def describe_file(path: str, delimiter: Optional[str] = None,
                  sheet: Union[str, int, None] = None) -> Dict[str, Any]:
    """
    Check a delimited file or an Excel workbook and return what a query needs
    to know about it: {"path", "delimiter", "columns"}. For a workbook, "path"
    is the CSV written from the sheet, "source" the workbook and "sheet" the
    sheet read.
    """
    path = os.path.abspath(os.path.expanduser(str(path)))
    if not os.path.isfile(path):
        raise FileNotFoundError(f"File not found: {path}")
    if is_excel(path):
        written = excel_to_csv(path, sheet=sheet)
        file = describe_file(written["path"], ",")
        file["source"] = path
        file["sheet"] = written["sheet"]
        return file
    if sheet is not None:
        raise ValueError(f"sheet is for Excel workbooks; {path} is not one.")
    if detect_format(path) != "csv":
        raise ValueError(
            f"register_file reads CSV, TSV and Excel files; {path} is JSONL. "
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
    sheet: Union[str, int, None] = None,
) -> Dict[str, Any]:
    """
    Write a copy of a CSV or TSV file sorted by one column, ready for a merge join.
    An Excel sheet is sorted too; its sorted copy is a CSV file.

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
        sheet: For an Excel workbook, the sheet name or its position from 0

    Returns:
        {"path": the sorted file, "rows": rows written, "engine": "rust" or "python"}

    Example:
        from streaming_sql_engine import Engine, sort_file

        feed = sort_file("feed.csv", "barcode")["path"]
        engine.register("feed", source(feed), ordered_by="barcode")
    """
    file = describe_file(path, delimiter, sheet)
    if key not in file["columns"]:
        raise ValueError(f"Column '{key}' not found in {file.get('source', file['path'])}. "
                         f"Available columns: {', '.join(file['columns'])}")
    if out_path is None:
        stem, extension = os.path.splitext(file.get("source", file["path"]))
        if "source" in file:
            extension = ".csv"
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
