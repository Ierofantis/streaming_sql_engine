"""
Excel sheets as file tables: the Rust reader and the Python reader (openpyxl)
must write the same CSV, and a query over a workbook must return the same
rows as the same query over that data in a CSV file.

Run with pytest, or directly:  python test/test_excel.py
"""

import datetime
import importlib
import sys
from pathlib import Path

# In a checkout the repository folder is the package itself.
_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT.parent) not in sys.path:
    sys.path.insert(0, str(_ROOT.parent))
_PKG = _ROOT.name

import pytest

openpyxl = pytest.importorskip("openpyxl")

_package = importlib.import_module(_PKG)
files = importlib.import_module(f"{_PKG}.core.files")
Engine = _package.Engine
excel_to_csv = _package.excel_to_csv
excel_sheets = _package.excel_sheets
sort_file = _package.sort_file

NATIVE = files._native_excel() is not None
needs_rust = pytest.mark.skipif(not NATIVE, reason="the Rust extension is not installed")

PRODUCTS = [
    ["ean", "name", "price", "stock", "active", "added", "note"],
    ["5200000000017", "Lamp, desk", 19.9, 4, True, datetime.datetime(2024, 1, 31), None],
    ["5200000000024", 'Drill "Pro"', 120, 0, False, datetime.datetime(2024, 2, 1, 13, 45, 10), "two\nlines"],
    [5200000000031, "Kettle", 0.25, 1500000, True, datetime.date(2023, 12, 25), " padded "],
    ["5200000000048", "Καφετιέρα", 1e-7, -3, None, None, "plain"],
    ["5200000000055", None, 12345678901234567890.0, 2.5, True, datetime.time(9, 5, 0), "x"],
]
FEED = [
    ["barcode", "supplier_price"],
    ["5200000000024", 99.5],
    ["5200000000017", 19.9],
    ["5200000000099", 1],
    ["5200000000031", 0.3],
]


@pytest.fixture(autouse=True)
def _cache(tmp_path, monkeypatch):
    monkeypatch.setenv("SSE_CACHE_DIR", str(tmp_path / "cache"))


def _workbook(path, sheets):
    book = openpyxl.Workbook()
    book.remove(book.active)
    for name, rows in sheets.items():
        sheet = book.create_sheet(name)
        for row in rows:
            sheet.append(row)
    book.save(path)
    return str(path)


def _book(tmp_path):
    return _workbook(tmp_path / "shop.xlsx", {"Products": PRODUCTS, "Feed": FEED})


def _python_only(monkeypatch):
    monkeypatch.setattr(files, "_native_excel", lambda: None)


def test_cells_are_written_as_text(tmp_path):
    written = excel_to_csv(_book(tmp_path), tmp_path / "out.csv")
    assert written["sheet"] == "Products" and written["rows"] == 5
    assert written["engine"] == ("rust" if NATIVE else "python")
    engine = Engine(use_native=False)
    engine.register_file("p", written["path"])
    rows = list(engine.query("SELECT p.ean, p.name, p.price, p.stock, p.active, p.added, p.note FROM p"))
    assert [tuple(row.values()) for row in rows] == [
        ("5200000000017", "Lamp, desk", "19.9", "4", "TRUE", "2024-01-31", None),
        ("5200000000024", 'Drill "Pro"', "120", "0", "FALSE", "2024-02-01 13:45:10", "two\nlines"),
        ("5200000000031", "Kettle", "0.25", "1500000", "TRUE", "2023-12-25", " padded "),
        ("5200000000048", "Καφετιέρα", "0.0000001", "-3", None, None, "plain"),
        ("5200000000055", None, "12345678901234570000", "2.5", "TRUE", "09:05:00", "x"),
    ]


@needs_rust
def test_rust_and_python_write_the_same_file(tmp_path, monkeypatch):
    ragged = [[None, None, None], [None, "id", "v", None, None], [None, 1, "a", "beyond the header"],
              [None, None, None], [None, 2, None], ["left of the header", 3, "c"]]
    book = _workbook(tmp_path / "b.xlsx", {"Products": PRODUCTS, "Feed": FEED, "Ragged": ragged})
    for sheet in ("Products", "Feed", "Ragged"):
        rust = excel_to_csv(book, tmp_path / f"rust-{sheet}.csv", sheet)
        with monkeypatch.context() as patched:
            _python_only(patched)
            python = excel_to_csv(book, tmp_path / f"python-{sheet}.csv", sheet)
        assert (rust["engine"], python["engine"]) == ("rust", "python")
        assert rust["rows"] == python["rows"], sheet
        assert Path(rust["path"]).read_bytes() == Path(python["path"]).read_bytes(), sheet
    assert Path(tmp_path / "rust-Ragged.csv").read_text(encoding="utf-8").splitlines() == [
        ",id,v", ",1,a", ",2,", "left of the header,3,c"]


@pytest.mark.parametrize("native", [True, False])
def test_a_query_over_a_workbook(tmp_path, monkeypatch, native):
    if native and not NATIVE:
        pytest.skip("the Rust extension is not installed")
    if not native:
        _python_only(monkeypatch)
    book = _book(tmp_path)
    assert excel_sheets(book) == ["Products", "Feed"]
    engine = Engine(use_native=native)
    engine.register_file("products", book)
    engine.register_file("feed", book, sheet="Feed")
    rows = list(engine.query("""
        SELECT p.ean, p.name, f.supplier_price
        FROM products p
        JOIN feed f ON p.ean = f.barcode
        WHERE p.price != f.supplier_price
    """))
    assert engine.last_execution == ("native" if native else "python")
    assert rows == [
        {"ean": "5200000000024", "name": 'Drill "Pro"', "supplier_price": "99.5"},
        {"ean": "5200000000031", "name": "Kettle", "supplier_price": "0.3"},
    ]
    by_position = Engine(use_native=native)
    by_position.register_file("feed", book, sheet=1)
    assert len(list(by_position.query("SELECT f.barcode FROM feed f WHERE f.supplier_price > 1"))) == 2


def test_the_copy_is_reused_until_the_workbook_changes(tmp_path):
    book = _book(tmp_path)
    first = excel_to_csv(book)
    again = excel_to_csv(book)
    assert first["engine"] != "cache" and again["engine"] == "cache" and again["path"] == first["path"]
    assert excel_to_csv(book, sheet="Feed")["path"] != first["path"]
    _workbook(book, {"Products": PRODUCTS[:2], "Feed": FEED})
    changed = excel_to_csv(book)
    assert changed["engine"] != "cache" and changed["rows"] == 1


def test_a_sorted_sheet_is_merge_joined(tmp_path):
    book = _book(tmp_path)
    products = sort_file(book, "ean")
    feed = sort_file(book, "barcode", sheet="Feed")
    assert products["path"].endswith("shop.sorted_by_ean.csv") and feed["rows"] == 4
    engine = Engine()
    engine.register_file("products", products["path"], ordered_by="ean")
    engine.register_file("feed", feed["path"], ordered_by="barcode")
    rows = list(engine.query("SELECT p.ean, f.supplier_price FROM products p JOIN feed f ON p.ean = f.barcode"))
    assert [row["ean"] for row in rows] == ["5200000000017", "5200000000024", "5200000000031"]


def test_mistakes_are_explained(tmp_path):
    book = _book(tmp_path)
    with pytest.raises(ValueError, match="Sheet 'Prices' not found .* Sheets: Products, Feed"):
        Engine().register_file("t", book, sheet="Prices")
    with pytest.raises(ValueError, match="there is no sheet 5"):
        Engine().register_file("t", book, sheet=5)
    with pytest.raises(ValueError, match="Column 'nope' not found in .*shop.xlsx"):
        Engine().register_file("t", book, ordered_by="nope")
    with pytest.raises(ValueError, match="is empty"):
        excel_to_csv(_workbook(tmp_path / "empty.xlsx", {"Blank": []}), tmp_path / "e.csv")
    csv_file = tmp_path / "plain.csv"
    csv_file.write_text("a\n1\n", encoding="utf-8")
    with pytest.raises(ValueError, match="sheet is for Excel workbooks"):
        Engine().register_file("t", str(csv_file), sheet="Feed")
    with pytest.raises(FileNotFoundError):
        Engine().register_file("t", str(tmp_path / "missing.xlsx"))


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-q"]))
