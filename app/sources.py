"""
File inspection and row sources for the File Compare app.
"""

import csv
import hashlib
import io
import json
import os
import re
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional

from ..storage.file_index import (
    JSONL_EXTENSIONS,
    detect_format,
    normalize_key,
    read_csv_header,
    record_is_open,
)

EXCEL_EXTENSIONS = {".xlsx", ".xlsm"}
SAMPLE_ROWS = 20
PROFILE_ROWS = 2000


def app_dir(*parts: str) -> Path:
    """Working directory of the app (demo files, converted files, run outputs)."""
    base = Path(os.environ.get("SSE_APP_HOME") or Path.home() / ".streaming_sql_engine" / "app")
    path = base.joinpath(*parts)
    path.mkdir(parents=True, exist_ok=True)
    return path


class ByteCounter:
    """Mutable progress of a file read: bytes consumed and rows yielded."""

    __slots__ = ("bytes", "rows", "total")

    def __init__(self, total: int = 0):
        self.bytes = 0
        self.rows = 0
        self.total = total


def iter_rows(path: str, counter: Optional[ByteCounter] = None) -> Iterator[Dict[str, Any]]:
    """
    Yield the rows of a CSV, TSV or JSONL file as dictionaries, one at a time.

    CSV values are strings; a short record is padded with None.
    """
    counter = counter or ByteCounter()
    counter.total = os.path.getsize(path)

    if detect_format(path) == "jsonl":
        with open(path, "rb") as f:
            for line in f:
                counter.bytes += len(line)
                if not line.strip():
                    continue
                try:
                    row = json.loads(line)
                except ValueError:
                    continue
                if isinstance(row, dict):
                    counter.rows += 1
                    yield row
        return

    columns, delimiter, data_offset = read_csv_header(path)
    width = len(columns)
    delim_b = delimiter.encode("utf-8")
    with open(path, "rb") as f:
        f.seek(data_offset)
        counter.bytes = data_offset
        pending = None
        for line in f:
            counter.bytes += len(line)
            if pending is not None:
                pending += line
                if record_is_open(pending, delim_b):
                    continue
                record, pending = pending, None
                values = _parse_quoted(record, delimiter)
            elif b'"' in line:
                if record_is_open(line, delim_b):
                    pending = line
                    continue
                values = _parse_quoted(line, delimiter)
            else:
                text = line.decode("utf-8", errors="replace").rstrip("\r\n")
                if not text:
                    continue
                values = text.split(delimiter)
            if values is None:
                continue
            if len(values) < width:
                values = values + [None] * (width - len(values))
            counter.rows += 1
            yield dict(zip(columns, values))


def _parse_quoted(record: bytes, delimiter: str) -> Optional[List[str]]:
    text = record.decode("utf-8", errors="replace").rstrip("\r\n")
    try:
        return next(csv.reader(io.StringIO(text, newline=""), delimiter=delimiter), None)
    except csv.Error:
        return None


def convert_excel(path: str) -> str:
    """Convert the first sheet of an Excel file to CSV once and return the CSV path."""
    try:
        import openpyxl
    except ImportError as exc:
        raise ValueError(
            "Reading Excel files needs the openpyxl package. Install it with: pip install openpyxl"
        ) from exc

    stat = os.stat(path)
    digest = hashlib.sha1(f"{path}|{stat.st_size}|{stat.st_mtime_ns}".encode()).hexdigest()[:16]
    target = app_dir("converted") / f"{Path(path).stem}-{digest}.csv"
    if target.exists():
        return str(target)

    workbook = openpyxl.load_workbook(path, read_only=True, data_only=True)
    try:
        sheet = workbook.worksheets[0]
        tmp = target.with_suffix(".tmp")
        with open(tmp, "w", newline="", encoding="utf-8") as out:
            writer = csv.writer(out)
            for values in sheet.iter_rows(values_only=True):
                if values is None or all(v is None for v in values):
                    continue
                writer.writerow(["" if v is None else v for v in values])
        tmp.replace(target)
    finally:
        workbook.close()
    return str(target)


def inspect_file(path: str) -> Dict[str, Any]:
    """Describe a file: format, size, columns, sample rows and an estimated row count."""
    path = os.path.expanduser(path.strip().strip('"'))
    if not path:
        raise ValueError("Enter a file path.")
    if not os.path.isfile(path):
        raise ValueError(f"File not found: {path}")

    ext = Path(path).suffix.lower()
    source_format = "csv"
    data_path = path
    if ext in EXCEL_EXTENSIONS:
        source_format = "excel"
        data_path = convert_excel(path)
    elif ext == ".xls":
        raise ValueError("Old .xls files are not supported. Save the file as .xlsx or .csv.")
    elif ext in JSONL_EXTENSIONS:
        source_format = "jsonl"

    size = os.path.getsize(data_path)
    if size == 0:
        raise ValueError(f"The file is empty: {path}")

    counter = ByteCounter()
    columns: List[str] = []
    profile: List[Dict[str, Any]] = []
    for row in iter_rows(data_path, counter):
        for name in row:
            if name not in columns:
                columns.append(name)
        profile.append(row)
        if len(profile) >= PROFILE_ROWS:
            break

    if detect_format(data_path) == "csv":
        columns, delimiter, _ = read_csv_header(data_path)
    else:
        delimiter = None
    if not columns:
        raise ValueError(f"No columns found in {path}. Is the first line a header?")
    blank = [c for c in columns if not c]
    if blank:
        raise ValueError(f"{path} has a column without a name in its header line.")
    if len(set(columns)) != len(columns):
        dup = next(c for c in columns if columns.count(c) > 1)
        raise ValueError(f"{path} has two columns named '{dup}'. Column names must be unique.")

    exact = counter.bytes >= size
    estimated_rows = len(profile) if exact else int(len(profile) * size / max(counter.bytes, 1))

    return {
        "path": path,
        "data_path": data_path,
        "name": Path(path).name,
        "format": source_format,
        "delimiter": delimiter,
        "size": os.path.getsize(path),
        "columns": columns,
        "rows": estimated_rows,
        "rows_exact": exact,
        "sample": [[_cell(row.get(c)) for c in columns] for row in profile[:SAMPLE_ROWS]],
        "_profile": profile,
    }


def _cell(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, (int, float, bool)):
        return value
    text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
    return text if len(text) <= 200 else text[:200] + "…"


# ------------------------------------------------------------- suggestions

_SYNONYMS = [
    {"ean", "ean13", "barcode", "gtin", "upc"},
    {"sku", "code", "mpn", "partnumber", "productcode", "itemcode", "ref", "reference"},
    {"id", "productid", "itemid", "pid"},
    {"price", "cost", "amount", "retailprice", "supplierprice", "unitprice", "wholesaleprice"},
    {"qty", "quantity", "stock", "availability", "inventory", "onhand"},
    {"name", "title", "productname", "description", "label"},
    {"brand", "manufacturer", "vendor", "maker"},
    {"category", "group", "family", "department"},
]
_KEY_HINTS = {"ean", "ean13", "barcode", "gtin", "upc", "sku", "id", "code", "mpn"}


def _tokens(name: str) -> List[str]:
    spaced = re.sub(r"([a-z0-9])([A-Z])", r"\1 \2", name)
    return [t for t in re.split(r"[^a-z0-9]+", spaced.lower()) if t]


def _name_score(a: str, b: str) -> float:
    ta, tb = _tokens(a), _tokens(b)
    if not ta or not tb:
        return 0.0
    ja, jb = "".join(ta), "".join(tb)
    if ja == jb:
        return 1.0
    for group in _SYNONYMS:
        hit_a = ja in group or any(t in group for t in ta)
        hit_b = jb in group or any(t in group for t in tb)
        if hit_a and hit_b:
            return 0.85
    shared = set(ta) & set(tb)
    if shared:
        return 0.6 * len(shared) / max(len(set(ta)), len(set(tb)))
    return 0.0


def _shape(values: List[str]) -> Optional[tuple]:
    if not values:
        return None
    digits = sum(v.replace(".", "", 1).replace("-", "", 1).isdigit() for v in values) / len(values)
    length = sum(len(v) for v in values) / len(values)
    return digits, length


def _column_values(profile: List[Dict[str, Any]], column: str) -> List[str]:
    values = []
    for row in profile:
        text = normalize_key(row.get(column))
        if text:
            values.append(text)
    return values


def suggest_mapping(info_a: Dict[str, Any], info_b: Dict[str, Any]) -> Dict[str, Any]:
    """Guess the key columns and the columns worth comparing between two files."""
    values_a = {c: _column_values(info_a["_profile"], c) for c in info_a["columns"]}
    values_b = {c: _column_values(info_b["_profile"], c) for c in info_b["columns"]}

    scored = []
    for ca in info_a["columns"]:
        va = values_a[ca]
        set_a = set(va)
        shape_a = _shape(va)
        unique_a = len(set_a) / len(va) if va else 0.0
        for cb in info_b["columns"]:
            vb = values_b[cb]
            set_b = set(vb)
            name = _name_score(ca, cb)
            overlap = len(set_a & set_b) / min(len(set_a), len(set_b)) if set_a and set_b else 0.0
            shape_b = _shape(vb)
            shape = 0.0
            if shape_a and shape_b:
                digit_gap = abs(shape_a[0] - shape_b[0])
                length_gap = abs(shape_a[1] - shape_b[1]) / max(shape_a[1], shape_b[1], 1)
                shape = max(0.0, 1 - digit_gap - length_gap)
            unique_b = len(set_b) / len(vb) if vb else 0.0
            scored.append({
                "a": ca, "b": cb, "name": name, "overlap": overlap, "shape": shape,
                "unique": min(unique_a, unique_b),
            })

    def key_score(s):
        hint = 0.15 if set(_tokens(s["a"])) & _KEY_HINTS or set(_tokens(s["b"])) & _KEY_HINTS else 0.0
        return (0.4 * s["name"] + 0.3 * s["overlap"] + 0.1 * s["shape"] + hint) * (0.4 + 0.6 * s["unique"])

    best = max(scored, key=key_score, default=None)
    key = None
    if best and key_score(best) > 0.15:
        key = {"a": best["a"], "b": best["b"], "confidence": round(min(key_score(best), 1.0), 2)}

    pairs = []
    used_b = {key["b"]} if key else set()
    for s in sorted(scored, key=lambda s: s["name"], reverse=True):
        if s["name"] < 0.6:
            break
        if key and s["a"] == key["a"]:
            continue
        if s["b"] in used_b or any(p["a"] == s["a"] for p in pairs):
            continue
        used_b.add(s["b"])
        pairs.append({"a": s["a"], "b": s["b"]})

    return {"key": key, "pairs": pairs}
