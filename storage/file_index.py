"""
Compact position index over a delimited (CSV/TSV) or JSONL file.

The index keeps two flat integer arrays (key hash, byte offset) in an
open-addressing hash table, about 16-32 bytes per row, instead of a Python
dict of lists. Rows are read back on demand through one memory map that stays
open for the life of the index. The mapped pages are operating-system file
cache: they show in a process's resident set as they are touched, but they
are not private memory and the system reclaims them under pressure.

Join keys are compared as text: the CSV value "123" matches the JSON number
123. Rows whose key is missing or empty are not indexed.
"""

import csv
import io
import json
import mmap
import os
from array import array
from typing import Any, Callable, Dict, List, Optional, Set

JSONL_EXTENSIONS = {".jsonl", ".ndjson"}
_DELIMITER_CANDIDATES = [",", ";", "\t", "|"]
_PROGRESS_EVERY = 50_000
_MAX_LOAD = 0.7


def detect_format(filename: str) -> str:
    """Return "jsonl" or "csv" from the file extension."""
    ext = os.path.splitext(filename)[1].lower()
    return "jsonl" if ext in JSONL_EXTENSIONS else "csv"


def sniff_delimiter(header_line: str) -> str:
    """Pick the delimiter that splits the header line into the most fields."""
    best, best_count = ",", 0
    for candidate in _DELIMITER_CANDIDATES:
        count = header_line.count(candidate)
        if count > best_count:
            best, best_count = candidate, count
    return best


def read_csv_header(filename: str, delimiter: Optional[str] = None):
    """
    Read the header record of a delimited file.

    Returns:
        (columns, delimiter, data_offset) where data_offset is the byte
        position of the first data record.
    """
    with open(filename, "rb") as f:
        raw = f.readline()
        # A quoted header field may contain a newline.
        while raw.count(b'"') % 2 == 1:
            more = f.readline()
            if not more:
                break
            raw += more
        data_offset = f.tell()

    text = raw.decode("utf-8-sig", errors="replace").rstrip("\r\n")
    if delimiter is None:
        delimiter = sniff_delimiter(text)
    columns = next(csv.reader(io.StringIO(text, newline=""), delimiter=delimiter), [])
    columns = [c.strip() for c in columns]
    return columns, delimiter, data_offset


def record_is_open(record: bytes, delimiter: bytes) -> bool:
    """
    True if the record ends inside a quoted field, so the next line is part of it.

    A quote opens a field only at the field's start. Anywhere else, as in
    `5" pipe`, it is an ordinary character, the way csv readers treat it.
    """
    inside = False
    size = len(record)
    at = record.find(b'"')
    while at != -1:
        if inside:
            if at + 1 < size and record[at + 1] == 34:  # doubled quote: a literal one
                at = record.find(b'"', at + 2)
                continue
            inside = False
        elif at == 0 or record[at - 1:at] == delimiter or record[at - 1] in (10, 13):
            inside = True
        at = record.find(b'"', at + 1)
    return inside


def normalize_key(value: Any) -> str:
    """Text form of a join key. Empty string means "no key"."""
    if value is None:
        return ""
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


class FilePositionIndex:
    """
    Hash index from join key to byte offsets in a CSV, TSV or JSONL file.

    Args:
        filename: Path to the file.
        key_column: Column to index.
        debug: Print build statistics.
        progress: Optional callback(rows_indexed, bytes_done, bytes_total),
            called periodically while the index is built and once at the end.
        file_format: "csv" or "jsonl"; detected from the extension if omitted.
        delimiter: Field delimiter for CSV; sniffed from the header if omitted.
    """

    def __init__(
        self,
        filename: str,
        key_column: str,
        debug: bool = False,
        progress: Optional[Callable[[int, int, int], None]] = None,
        file_format: Optional[str] = None,
        delimiter: Optional[str] = None,
    ):
        self.filename = filename
        self.key_column = key_column
        self.debug = debug
        self.file_format = file_format or detect_format(filename)
        self.file_size = os.path.getsize(filename)
        self.columns: List[str] = []
        self.delimiter = delimiter
        self._data_offset = 0
        self._key_idx = -1
        self._rows = 0

        self._file = None
        self._mm = None

        if self.file_format == "csv":
            self.columns, self.delimiter, self._data_offset = read_csv_header(filename, delimiter)
            if key_column not in self.columns:
                raise KeyError(
                    f"Column '{key_column}' not found in {filename}. "
                    f"Available columns: {', '.join(self.columns)}"
                )
            self._key_idx = self.columns.index(key_column)

        self._size = self._initial_capacity()
        self._mask = self._size - 1
        self._hashes = array("q", [0]) * self._size
        self._positions = array("q", [-1]) * self._size

        if self.file_format == "csv":
            self._build_csv(progress)
        else:
            self._build_jsonl(progress)

        if progress:
            progress(self._rows, self.file_size, self.file_size)
        if self.debug:
            print(
                f"      File index built: {self._rows:,} rows, "
                f"{self.memory_bytes() / 1_048_576:.1f} MB"
            )

        if self.file_size > 0:
            self._file = open(filename, "rb")
            self._mm = mmap.mmap(self._file.fileno(), 0, access=mmap.ACCESS_READ)

    # ------------------------------------------------------------------ build

    def _initial_capacity(self) -> int:
        """Estimate the row count from the first lines to avoid regrowing."""
        estimate = 1024
        try:
            with open(self.filename, "rb") as f:
                f.seek(self._data_offset)
                sample = f.read(262_144)
            lines = sample.count(b"\n")
            if lines:
                avg = len(sample) / lines
                estimate = int((self.file_size - self._data_offset) / avg) + 1
        except OSError:
            pass
        size = 1024
        while size * _MAX_LOAD < estimate:
            size *= 2
        return size

    def _insert(self, h: int, pos: int):
        if (self._rows + 1) > self._size * _MAX_LOAD:
            self._grow()
        mask = self._mask
        positions = self._positions
        i = h & mask
        while positions[i] != -1:
            i = (i + 1) & mask
        positions[i] = pos
        self._hashes[i] = h
        self._rows += 1

    def _grow(self):
        old_hashes, old_positions = self._hashes, self._positions
        self._size *= 2
        self._mask = self._size - 1
        self._hashes = array("q", [0]) * self._size
        self._positions = array("q", [-1]) * self._size
        mask, hashes, positions = self._mask, self._hashes, self._positions
        for h, pos in zip(old_hashes, old_positions):
            if pos == -1:
                continue
            i = h & mask
            while positions[i] != -1:
                i = (i + 1) & mask
            positions[i] = pos
            hashes[i] = h

    def _build_csv(self, progress):
        key_idx = self._key_idx
        delim_b = self.delimiter.encode("utf-8")
        is_last = key_idx == len(self.columns) - 1
        insert = self._insert
        since_progress = 0

        with open(self.filename, "rb") as f:
            f.seek(self._data_offset)
            pos = self._data_offset
            pending = None
            pending_start = 0

            for line in f:
                start = pos
                pos += len(line)

                if pending is not None:
                    # Inside a quoted field that spans lines.
                    pending += line
                    if record_is_open(pending, delim_b):
                        continue
                    record, start = pending, pending_start
                    pending = None
                    key = self._key_from_quoted(record)
                elif b'"' in line:
                    if record_is_open(line, delim_b):
                        pending, pending_start = line, start
                        continue
                    key = self._key_from_quoted(line)
                else:
                    parts = line.split(delim_b, key_idx + 1)
                    if len(parts) <= key_idx:
                        continue
                    raw = parts[key_idx]
                    if is_last:
                        raw = raw.rstrip(b"\r\n")
                    key = raw.decode("utf-8", errors="replace").strip()

                if not key:
                    continue
                insert(hash(key), start)

                since_progress += 1
                if progress and since_progress >= _PROGRESS_EVERY:
                    since_progress = 0
                    progress(self._rows, pos, self.file_size)

    def _key_from_quoted(self, record: bytes) -> str:
        values = self._parse_csv_record(record)
        if values is None or len(values) <= self._key_idx:
            return ""
        return values[self._key_idx].strip()

    def _build_jsonl(self, progress):
        key_column = self.key_column
        insert = self._insert
        since_progress = 0

        with open(self.filename, "rb") as f:
            pos = 0
            for line in f:
                start = pos
                pos += len(line)
                if not line.strip():
                    continue
                try:
                    obj = json.loads(line)
                except ValueError:
                    continue
                if not isinstance(obj, dict):
                    continue
                key = normalize_key(obj.get(key_column))
                if not key:
                    continue
                insert(hash(key), start)

                since_progress += 1
                if progress and since_progress >= _PROGRESS_EVERY:
                    since_progress = 0
                    progress(self._rows, pos, self.file_size)

    # ------------------------------------------------------------------- read

    def _parse_csv_record(self, record: bytes) -> Optional[List[str]]:
        text = record.decode("utf-8", errors="replace").rstrip("\r\n")
        try:
            return next(csv.reader(io.StringIO(text, newline=""), delimiter=self.delimiter), None)
        except csv.Error:
            return None

    def _read_row(self, pos: int) -> Optional[Dict[str, Any]]:
        mm = self._mm
        size = len(mm)
        end = mm.find(b"\n", pos)
        if end == -1:
            end = size
        raw = mm[pos:end]

        if self.file_format == "jsonl":
            try:
                row = json.loads(raw)
            except ValueError:
                return None
            return row if isinstance(row, dict) else None

        if b'"' in raw:
            # Extend across newlines that sit inside a quoted field.
            delim_b = self.delimiter.encode("utf-8")
            while record_is_open(raw, delim_b) and end < size:
                nxt = mm.find(b"\n", end + 1)
                end = size if nxt == -1 else nxt
                raw = mm[pos:end]
            values = self._parse_csv_record(raw)
            if values is None:
                return None
        else:
            values = raw.rstrip(b"\r").decode("utf-8", errors="replace").split(self.delimiter)

        columns = self.columns
        if len(values) < len(columns):
            values = values + [None] * (len(columns) - len(values))
        return dict(zip(columns, values))

    def get_positions(self, key_value: Any) -> List[int]:
        """Byte offsets of candidate rows for a key (hash matches), in file order."""
        key = normalize_key(key_value)
        if not key or self._rows == 0:
            return []
        h = hash(key)
        mask, hashes, positions = self._mask, self._hashes, self._positions
        found = []
        i = h & mask
        while positions[i] != -1:
            if hashes[i] == h:
                found.append(positions[i])
            i = (i + 1) & mask
        if len(found) > 1:
            found.sort()
        return found

    def get_rows(self, key_value: Any, required_columns: Optional[Set[str]] = None) -> List[Dict]:
        """Rows whose key equals key_value, read from disk in file order."""
        positions = self.get_positions(key_value)
        if not positions:
            return []
        key = normalize_key(key_value)
        key_column = self.key_column
        rows = []
        for pos in positions:
            row = self._read_row(pos)
            # Hash matches are candidates only; confirm against the real key.
            if row is None or normalize_key(row.get(key_column)) != key:
                continue
            if required_columns:
                row = {k: v for k, v in row.items() if k in required_columns}
            rows.append(row)
        return rows

    # ------------------------------------------------------------------- misc

    def memory_bytes(self) -> int:
        """Bytes held by the index arrays."""
        return self._size * (self._hashes.itemsize + self._positions.itemsize)

    def get_total_rows(self) -> int:
        return self._rows

    def __len__(self):
        return self._rows

    def close(self):
        if self._mm is not None:
            self._mm.close()
            self._mm = None
        if self._file is not None:
            self._file.close()
            self._file = None

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass
