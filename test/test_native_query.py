"""
Tests for file tables (Engine.register_file) and for running their queries
in the Rust extension.

The rule under test: a query over file tables returns the same rows, in the
same order, whether Rust or the Python operators run it. Most tests run each
query both ways and compare.

Run with pytest, or directly:  python test/test_native_query.py
"""

import gc
import os
import random
import sys
from pathlib import Path

# In a checkout the repository folder is the package itself.
_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT.parent) not in sys.path:
    sys.path.insert(0, str(_ROOT.parent))
_PKG = _ROOT.name

import importlib

import pytest

Engine = importlib.import_module(_PKG).Engine

needs_native = pytest.mark.skipif(
    not Engine.native_available(),
    reason="the Rust extension is not built (run: maturin develop --release in native/)",
)


def _write(path, text):
    path.write_text(text, encoding="utf-8", newline="")
    return str(path)


ORDERS = (
    "id,sku,qty,note\r\n"
    "1,A,5,first\r\n"
    "2,B,10,\"with, comma\"\r\n"
    "3,,7,no sku\r\n"
    "4,C,abc,\"line one\nline two\"\r\n"
    "5,A,1e1,\"say \"\"hi\"\"\"\r\n"
    "\r\n"
    "6,Z,-3\r\n"
    "7, A,02,space before the key\r\n"
    "8,É,2.50,ünïcode\r\n"
    "9,B,,extra,cells,here\r\n"
)
STOCK = (
    "sku;stock;supplier\n"
    "A;100;s1\n"
    "B;0;s2\n"
    "A;50;\n"
    ";7;s1\n"
    "C;;s9\n"
    "É;3;s2\n"
)
SUPPLIERS = (
    "code\tname\n"
    "s1\tNorth\n"
    "s2\tSouth\n"
    "s2\tSouth again\n"
)


def _tables(tmp_path):
    return {
        "orders": _write(tmp_path / "orders.csv", ORDERS),
        "stock": _write(tmp_path / "stock.csv", STOCK),
        "suppliers": _write(tmp_path / "suppliers.tsv", SUPPLIERS),
    }


def _run(tables, sql, native, **options):
    """(rows or error name, how it ran) for one query."""
    engine = Engine(use_native=native, **options)
    for name, path in tables.items():
        engine.register_file(name, path)
    try:
        return list(engine.query(sql)), engine.last_execution
    except Exception as error:  # the two paths must fail alike, too
        return type(error).__name__, engine.last_execution


def _same(tables, sql, **options):
    """Run the query both ways, check they agree, return (rows, how Rust ran it)."""
    native_rows, how = _run(tables, sql, True, **options)
    python_rows, python_how = _run(tables, sql, False, **options)
    assert python_how == "python"
    assert native_rows == python_rows, f"{sql}\nrust:   {native_rows}\npython: {python_rows}"
    return native_rows, how


QUERIES = [
    "SELECT o.id, o.sku, o.qty, o.note FROM orders o",
    "SELECT o.id, s.stock FROM orders o JOIN stock s ON o.sku = s.sku",
    "SELECT o.id, s.stock FROM orders o LEFT JOIN stock s ON o.sku = s.sku",
    "SELECT o.id FROM orders o LEFT JOIN stock s ON o.sku = s.sku WHERE s.sku IS NULL",
    "SELECT o.id, s.stock FROM orders o LEFT JOIN stock s ON o.sku = s.sku WHERE s.sku IS NOT NULL",
    "SELECT o.id, s.stock, p.name FROM orders o JOIN stock s ON o.sku = s.sku JOIN suppliers p ON s.supplier = p.code",
    "SELECT o.id, s.stock, p.name FROM orders o LEFT JOIN stock s ON o.sku = s.sku LEFT JOIN suppliers p ON s.supplier = p.code",
    "SELECT o.id, p.name FROM orders o LEFT JOIN stock s ON o.sku = s.sku JOIN suppliers p ON s.supplier = p.code",
    "SELECT o.id, o.qty FROM orders o WHERE o.qty > 5",
    "SELECT o.id, o.qty FROM orders o WHERE o.qty >= 2.5 AND o.qty < 10",
    "SELECT o.id, o.qty FROM orders o WHERE o.qty = 10",
    "SELECT o.id, o.qty FROM orders o WHERE o.qty != 10",
    "SELECT o.id, o.qty FROM orders o WHERE o.qty > -5",
    "SELECT o.id, o.qty FROM orders o WHERE o.qty = '10'",
    "SELECT o.id FROM orders o WHERE o.sku IN ('A', 'C')",
    "SELECT o.id FROM orders o WHERE o.sku NOT IN ('A', 'C')",
    "SELECT o.id FROM orders o WHERE o.qty IN (5, 10.0, -3)",
    "SELECT o.id FROM orders o WHERE o.sku IS NULL OR o.qty IS NULL",
    "SELECT o.id FROM orders o WHERE NOT (o.sku = 'A' OR o.sku = 'B')",
    "SELECT o.id FROM orders o WHERE o.note",
    "SELECT o.id, s.stock FROM orders o JOIN stock s ON o.sku = s.sku WHERE o.id < 5 AND s.stock LIKE '1%'",
    "SELECT o.id FROM orders o WHERE o.note LIKE '%line%'",
    "SELECT o.id FROM orders o WHERE o.note NOT LIKE '%i%' OR o.sku LIKE '_'",
    "SELECT o.id, s.stock FROM orders o LEFT JOIN stock s ON o.sku = s.sku WHERE NOT s.stock LIKE '%0'",
    "SELECT o.id FROM orders o WHERE o.sku < o.note",
    "SELECT o.id AS same, o.sku AS same FROM orders o WHERE o.id <= 3",
    "SELECT o.id, s.stock FROM orders o JOIN stock s ON o.sku = s.sku WHERE s.stock > 10 AND o.qty > 1",
    "SELECT o.id, s.stock FROM orders o LEFT JOIN stock s ON o.sku = s.sku WHERE s.stock > 10 OR o.id = 6",
    "SELECT o.id, s.stock FROM orders o LEFT JOIN stock s ON o.sku = s.sku WHERE o.qty = s.stock",
]

# Parts Rust leaves to Python: arithmetic, an unknown column, an unqualified one.
PARTLY_PYTHON = [
    "SELECT o.id, o.qty FROM orders o WHERE o.id + 0 = 3",
    "SELECT o.id, o.missing FROM orders o WHERE o.id = 1",
    "SELECT o.id, o.note FROM orders o WHERE o.missing = 1",
    "SELECT o.id FROM orders o WHERE o.note LIKE o.sku",
    "SELECT id FROM orders o WHERE o.id = 1",
    "SELECT o.id, 'x' AS tag FROM orders o JOIN stock s ON o.sku = s.sku WHERE s.stock >= 50",
]

# Joins the Python operators define in their own way; Rust stays out.
PYTHON_ONLY = [
    "SELECT o.id FROM orders o JOIN stock s ON s.sku = o.sku",
    "SELECT o.id FROM orders o JOIN stock s ON o.nope = s.sku",
]


@needs_native
@pytest.mark.parametrize("sql", QUERIES)
def test_rust_and_python_return_the_same_rows(tmp_path, sql):
    _, how = _same(_tables(tmp_path), sql)
    assert how == "native"


@needs_native
@pytest.mark.parametrize("sql", PARTLY_PYTHON)
def test_python_finishes_what_rust_cannot_express(tmp_path, sql):
    _, how = _same(_tables(tmp_path), sql)
    assert how == "native+python"


@needs_native
@pytest.mark.parametrize("sql", PYTHON_ONLY)
def test_unusual_joins_stay_in_python(tmp_path, sql):
    _, how = _same(_tables(tmp_path), sql)
    assert how == "python"


def test_file_table_values(tmp_path):
    """Text as written, None for an empty cell, padding and cutting to the header."""
    tables = _tables(tmp_path)
    for native in (True, False):
        if native and not Engine.native_available():
            continue
        rows, _ = _run(tables, "SELECT o.id, o.sku, o.qty, o.note FROM orders o", native)
        assert rows[0] == {"id": "1", "sku": "A", "qty": "5", "note": "first"}
        assert rows[1]["note"] == "with, comma"
        assert rows[2]["sku"] is None
        assert rows[3]["note"] == "line one\nline two"
        assert rows[4]["note"] == 'say "hi"'
        assert rows[5] == {"id": "6", "sku": "Z", "qty": "-3", "note": None}  # short row
        assert rows[6]["sku"] == " A"  # kept as written
        assert rows[7] == {"id": "8", "sku": "É", "qty": "2.50", "note": "ünïcode"}
        assert rows[8] == {"id": "9", "sku": "B", "qty": None, "note": "extra"}  # long row
        assert len(rows) == 9  # the blank line is not a row


def test_joins_follow_sql_rules_for_empty_keys(tmp_path):
    tables = _tables(tmp_path)
    for native in (True, False):
        if native and not Engine.native_available():
            continue
        inner, _ = _run(tables, "SELECT o.id, s.stock FROM orders o JOIN stock s ON o.sku = s.sku", native)
        # Order 3 has no sku and stock has a row without one: they do not match.
        assert [r["id"] for r in inner] == ["1", "1", "2", "4", "5", "5", "8", "9"]
        assert [r["stock"] for r in inner[:3]] == ["100", "50", "0"]  # matches in file order
        left, _ = _run(tables, "SELECT o.id, s.stock FROM orders o LEFT JOIN stock s ON o.sku = s.sku", native)
        assert {r["id"] for r in left if r["stock"] is None} == {"3", "4", "6", "7"}


@needs_native
def test_first_match_only(tmp_path):
    rows, how = _same(
        _tables(tmp_path),
        "SELECT o.id, s.stock, p.name FROM orders o JOIN stock s ON o.sku = s.sku "
        "LEFT JOIN suppliers p ON s.supplier = p.code",
        first_match_only=True,
    )
    assert how == "native"
    assert [r["id"] for r in rows] == ["1", "2", "4", "5", "8", "9"]
    assert rows[1]["name"] == "South"


@needs_native
def test_other_sources_keep_the_query_in_python(tmp_path):
    tables = _tables(tmp_path)
    engine = Engine()
    engine.register_file("orders", tables["orders"])
    engine.register("stock", lambda: iter([{"sku": "A", "stock": 100}]))
    rows = list(engine.query("SELECT o.id, s.stock FROM orders o JOIN stock s ON o.sku = s.sku"))
    assert engine.last_execution == "python"
    assert rows == [{"id": "1", "stock": 100}, {"id": "5", "stock": 100}]


_VALUES = ["", "1", "2", "3", "10", "01", " 2", "2 ", "1.0", "2.50", " 2.5 ", "1e1", "1_0", "1__0", "abc", "ABC",
           "-3", "+4", "0", "é", "nan", "inf", "1e", ".5", "5.", "0x10", "9" * 45, "-", "1 000", "1,5"]
_KEYS = ["A", "B", "C", "a", " A", "", "1", "01", "é"]


def _random_tables(tmp_path, rng, rows=60):
    def table(name, header, makers):
        lines = [",".join(header)]
        for number in range(rows):
            lines.append(",".join(f'"{maker(number)}"' if rng.random() < 0.2 else maker(number) for maker in makers))
        return _write(tmp_path / f"{name}.csv", "\n".join(lines) + "\n")

    key = lambda _: rng.choice(_KEYS)
    value = lambda _: rng.choice(_VALUES).replace(",", ";")
    return {
        "orders": table("orders", ["id", "sku", "qty", "note"], [str, key, value, value]),
        "stock": table("stock", ["sku", "stock", "supplier"], [key, value, key]),
        "suppliers": table("suppliers", ["code", "name"], [key, value]),
    }


def _random_condition(rng, columns, depth=0):
    def atom():
        roll = rng.random()
        if roll < 0.55:
            return rng.choice(columns)
        if roll < 0.75:
            return "'" + rng.choice(_VALUES + _KEYS).replace("'", "") + "'"
        return rng.choice(["0", "1", "2", "3", "10", "2.5", "1.0", "-3", "-0.5", "1e1", "100"])

    roll = rng.random()
    if depth < 3 and roll < 0.30:
        joiner = rng.choice(["AND", "OR"])
        return f"({_random_condition(rng, columns, depth + 1)} {joiner} {_random_condition(rng, columns, depth + 1)})"
    if depth < 3 and roll < 0.38:
        return f"NOT {_random_condition(rng, columns, depth + 1)}"
    if roll < 0.46:
        return f"{rng.choice(columns)} IS {rng.choice(['', 'NOT '])}NULL"
    if roll < 0.56:
        options = ", ".join(atom() for _ in range(rng.randint(1, 4)))
        return f"{rng.choice(columns)} {rng.choice(['', 'NOT '])}IN ({options})"
    if roll < 0.60:
        return rng.choice(columns)
    if roll < 0.70:
        pattern = "".join(rng.choice(["%", "%", "_", "1", "0", ".", " ", "A", "b", "é", "-"]) for _ in range(rng.randint(0, 5)))
        return f"{rng.choice(columns)} {rng.choice(['', 'NOT '])}LIKE '{pattern}'"
    if roll < 0.74:  # no native form: Python applies it
        return f"{rng.choice(columns)} + 1 > 2"
    return f"{atom()} {rng.choice(['=', '!=', '<>', '<', '>', '<=', '>='])} {atom()}"


@needs_native
def test_random_queries_agree(tmp_path):
    rng = random.Random(20261205)
    tables = _random_tables(tmp_path, rng)
    orders = ["o.id", "o.sku", "o.qty", "o.note"]
    stock = ["s.sku", "s.stock", "s.supplier"]
    suppliers = ["p.code", "p.name"]
    ran = {"native": 0, "native+python": 0}
    for _ in range(400):
        shape = rng.randrange(3)
        join = lambda: rng.choice(["JOIN", "LEFT JOIN"])
        if shape == 0:
            columns, source = orders, "orders o"
        elif shape == 1:
            columns, source = orders + stock, f"orders o {join()} stock s ON o.sku = s.sku"
        else:
            columns = orders + stock + suppliers
            source = (f"orders o {join()} stock s ON o.sku = s.sku "
                      f"{join()} suppliers p ON {rng.choice(['s.supplier', 'o.sku'])} = p.code")
        select = ", ".join(rng.sample(columns, rng.randint(1, min(4, len(columns)))))
        sql = f"SELECT {select} FROM {source} WHERE {_random_condition(rng, columns)}"
        _, how = _same(tables, sql, first_match_only=rng.random() < 0.15)
        ran[how] += 1
    assert ran["native"] > 250 and ran["native+python"] > 5, ran


def _big_orders(tmp_path, rows, quote_trap=False):
    """A file of several megabytes, so that it is read in more than one range."""
    lines = ["id,sku,qty,note"]
    for number in range(rows):
        note = f'5" pipe {number}' if quote_trap and number % 7 == 0 else f"note {number} " + "x" * 60
        lines.append(f"{number},K{number % 5000},{number % 97},{note}")
    return _write(tmp_path / "big_orders.csv", "\n".join(lines) + "\n")


def _big_tables(tmp_path, quote_trap=False):
    stock = ["sku,stock,supplier"] + [f"K{n},{n * 3},s{n % 4}" for n in range(0, 5000, 2)]
    stock += [f"K{n},dup,s9" for n in range(0, 5000, 500)]
    return {
        "orders": _big_orders(tmp_path, 60_000, quote_trap),
        "stock": _write(tmp_path / "big_stock.csv", "\n".join(stock) + "\n"),
    }


@needs_native
@pytest.mark.parametrize("quote_trap", [False, True])
def test_rows_keep_file_order_across_ranges_and_threads(tmp_path, quote_trap):
    """quote_trap: quotes inside unquoted cells, which rules out cutting the file blindly."""
    tables = _big_tables(tmp_path, quote_trap)
    assert os.path.getsize(tables["orders"]) > 3 << 20
    for sql in [
        "SELECT o.id, o.note, s.stock FROM orders o JOIN stock s ON o.sku = s.sku WHERE o.qty < 50",
        "SELECT o.id, s.stock FROM orders o LEFT JOIN stock s ON o.sku = s.sku WHERE s.sku IS NULL",
        "SELECT o.id FROM orders o WHERE o.qty = 96",
    ]:
        rows, how = _same(tables, sql)
        assert how == "native"
        ids = [int(r["id"]) for r in rows]
        assert ids == sorted(ids) and len(rows) > 500


@needs_native
def test_stopping_early_releases_the_files(tmp_path):
    tables = _big_tables(tmp_path)
    engine = Engine()
    for name, path in tables.items():
        engine.register_file(name, path)
    rows = engine.query("SELECT o.id, s.stock FROM orders o JOIN stock s ON o.sku = s.sku")
    assert [next(rows)["id"] for _ in range(3)] == ["0", "0", "2"]
    rows.close()
    del rows
    gc.collect()
    os.remove(tables["orders"])  # on Windows this fails while the file is still mapped
    os.remove(tables["stock"])


def test_register_file_refuses_what_it_cannot_read(tmp_path):
    engine = Engine()
    with pytest.raises(FileNotFoundError):
        engine.register_file("t", str(tmp_path / "absent.csv"))
    with pytest.raises(ValueError, match="JSONL"):
        engine.register_file("t", _write(tmp_path / "rows.jsonl", '{"a": 1}\n'))
    with pytest.raises(ValueError, match="two columns named"):
        engine.register_file("t", _write(tmp_path / "twice.csv", "a,b,a\n1,2,3\n"))
    with pytest.raises(ValueError, match="No columns"):
        engine.register_file("t", _write(tmp_path / "empty.csv", ""))


def test_header_only_file(tmp_path):
    tables = {"orders": _write(tmp_path / "o.csv", "id,sku\n"), "stock": _write(tmp_path / "s.csv", "sku,stock\n")}
    for native in (True, False):
        if native and not Engine.native_available():
            continue
        rows, _ = _run(tables, "SELECT o.id, s.stock FROM orders o LEFT JOIN stock s ON o.sku = s.sku", native)
        assert rows == []


_LIKE_TEXTS = ["Lamp", "lamp", "Desk Lamp", "L", "", "aab", "aaab", "abab", "50% off", "a_b", "two\nlines", "é", "Λάμπα",
               "Λαμπτήρας", "😀", "a😀b", "x.y", "[a]", "a\\b", "mississippi"]


@pytest.mark.parametrize("pattern, expected", [
    ("Lamp", ["Lamp"]),
    ("%amp", ["Lamp", "lamp", "Desk Lamp"]),
    ("L%", ["Lamp", "L"]),
    ("%", [text for text in _LIKE_TEXTS if text]),
    ("%%", [text for text in _LIKE_TEXTS if text]),
    ("", []),
    ("_", ["L", "é", "😀"]),
    ("a_b", ["aab", "a_b", "a😀b", "a\\b"]),
    ("%ab", ["aab", "aaab", "abab"]),
    ("a%a%b", ["aab", "aaab", "abab"]),
    ("Λ%", ["Λάμπα", "Λαμπτήρας"]),
    ("Λ_μπα", ["Λάμπα"]),
    ("two%lines", ["two\nlines"]),
    ("x.y", ["x.y"]),
    ("[a]", ["[a]"]),
    ("%iss%ip%", ["mississippi"]),
    ("%\\%", ["a\\b"]),
])
def test_like(tmp_path, pattern, expected):
    """The same on both paths. An empty cell is like nothing, so NOT LIKE keeps it."""
    path = _write(tmp_path / "t.csv", "n,x\n" + "".join(f'{n},"{text}"\n' for n, text in enumerate(_LIKE_TEXTS)))
    for native in (True, False):
        if native and not Engine.native_available():
            continue
        rows, how = _run({"t": path}, f"SELECT t.x FROM t WHERE t.x LIKE '{pattern}'", native)
        assert [row["x"] for row in rows] == expected
        assert how == ("native" if native else "python")
        others = [text or None for text in _LIKE_TEXTS if text not in expected]
        for test in (f"t.x NOT LIKE '{pattern}'", f"NOT t.x LIKE '{pattern}'", f"NOT (t.x LIKE '{pattern}')"):
            rows, _ = _run({"t": path}, f"SELECT t.x FROM t WHERE {test}", native)
            assert [row["x"] for row in rows] == others, test


def test_in_and_negative_numbers_on_plain_sources():
    """Both used to return no rows at all."""
    engine = Engine()
    engine.register("t", lambda: iter([{"x": "1", "n": 5}, {"x": "2", "n": -2}, {"x": "abc", "n": 0}]))
    run = lambda where: [row["x"] for row in engine.query(f"SELECT t.x FROM t WHERE {where}")]
    assert run("t.x IN ('1', 'abc')") == ["1", "abc"]
    assert run("t.x IN (1, 2)") == ["1", "2"]
    assert run("t.x NOT IN ('1')") == ["2", "abc"]
    assert run("t.n > -3") == ["1", "2", "abc"]
    assert run("t.n = -2") == ["2"]
    assert run("t.n + 1 > 1") == ["1"]


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-q"]))
