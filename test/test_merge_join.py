"""
Merge joins over sorted file tables: the Rust merge join, the Python merge
join, the Python lookup join and the Rust hash join must return the same rows.

Run with pytest, or directly:  python test/test_merge_join.py
"""

import csv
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

_package = importlib.import_module(_PKG)
Engine = _package.Engine
sort_file = _package.sort_file

QUERIES = [
    "SELECT a.id, a.x, b.y FROM a JOIN b ON a.id = b.bid",
    "SELECT a.id, a.x, b.y, b.txt FROM a LEFT JOIN b ON a.id = b.bid",
    "SELECT a.id, b.y FROM a LEFT JOIN b ON a.id = b.bid WHERE b.bid IS NULL",
    "SELECT a.id, b.y, c.z FROM a JOIN b ON a.id = b.bid JOIN c ON a.id = c.cid WHERE a.x > 30",
    "SELECT a.id, b.y, c.z FROM a LEFT JOIN b ON a.id = b.bid LEFT JOIN c ON a.id = c.cid "
    "WHERE b.y < 50 OR c.cid IS NULL",
    # The second join takes its key from b, not from the first table: a hash (or lookup) join.
    "SELECT a.id, b.y, c.z FROM a JOIN b ON a.id = b.bid JOIN c ON b.bid = c.cid",
    "SELECT a.id, a.x * 2 AS d, b.y FROM a JOIN b ON a.id = b.bid WHERE b.y != a.x",
]


def _write(path, header, rows, final_newline=True):
    with open(path, "w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(header)
        writer.writerows(rows)
    if not final_newline:
        with open(path, "rb+") as handle:
            handle.seek(-2, 2)
            handle.truncate()
    return str(path)


def _keys(rng, count, span):
    keys = []
    for _ in range(count):
        chance = rng.random()
        if chance < 0.02:
            keys.append("")                                   # NULL: matches nothing
        elif chance < 0.04:
            keys.append('k"q' + str(rng.randrange(span)))     # needs quoting
        elif chance < 0.06:
            keys.append("é" + str(rng.randrange(span)))       # not ASCII
        else:
            keys.append(str(rng.randrange(span)).zfill(6))
    return keys


def _files(folder, count, span, padding):
    rng = random.Random(count)
    a = _write(folder / "a.csv", ["id", "x", "note"],
               [[key, str(rng.randrange(100)), "n, " + "p" * padding] for key in _keys(rng, count, span)])
    b = _write(folder / "b.csv", ["bid", "y", "txt"],
               [[key, str(rng.randrange(100)), 'say "hi"\nline2' if number % 50 == 0 else "t"]
                for number, key in enumerate(_keys(rng, count, span))], final_newline=False)
    c = _write(folder / "c.csv", ["cid", "z"],
               [[key, str(rng.randrange(100))] for key in _keys(rng, count // 2, span)])
    return [sort_file(a, "id")["path"], sort_file(b, "bid")["path"], sort_file(c, "cid")["path"]]


def _run(paths, sql, native, ordered, first_match_only=False):
    engine = Engine(use_native=native, first_match_only=first_match_only)
    for name, path, column in zip("abc", paths, ("id", "bid", "cid")):
        engine.register_file(name, path, ordered_by=column if ordered else None)
    return [tuple(row.items()) for row in engine.query(sql)], engine.last_execution


# 300 rows fit one range; 40,000 padded rows are several megabytes, so the
# Rust path cuts the first table into ranges and each finds its own place.
@pytest.mark.parametrize("count, span, padding", [(300, 80, 0), (40000, 20000, 60)])
def test_every_join_returns_the_same_rows(tmp_path, count, span, padding):
    paths = _files(tmp_path, count, span, padding)
    native = Engine.native_available()
    for sql in QUERIES:
        for first_match_only in (False, True):
            merge, how = _run(paths, sql, False, True, first_match_only)
            lookup, _ = _run(paths, sql, False, False, first_match_only)
            assert how == "python" and merge, sql
            assert sorted(map(repr, merge)) == sorted(map(repr, lookup)), sql
            if native:
                rust_merge, how = _run(paths, sql, True, True, first_match_only)
                rust_hash, _ = _run(paths, sql, True, False, first_match_only)
                assert how in ("native", "native+python"), sql
                assert rust_merge == merge, sql              # the same rows in the same order
                assert sorted(map(repr, rust_hash)) == sorted(map(repr, merge)), sql


def test_the_planner_merges_only_on_a_key_of_the_first_table(tmp_path):
    native_module = importlib.import_module(f"{_PKG}.core.native")
    parser = importlib.import_module(f"{_PKG}.core.parser")
    planner = importlib.import_module(f"{_PKG}.core.planner")
    paths = _files(tmp_path, 300, 80, 0)

    def merges(sql, ordered=("id", "bid", "cid")):
        engine = Engine()
        for name, path, column in zip("abc", paths, ordered):
            engine.register_file(name, path, ordered_by=column)
        plan = planner.build_logical_plan(parser.parse_sql(sql), engine._sources.keys())
        return native_module.plan_native(plan, engine._source_metadata)["merge"]

    assert merges(QUERIES[0]) == [True]
    assert merges(QUERIES[3]) == [True, True]
    assert merges(QUERIES[5]) == [True, False]
    assert merges(QUERIES[0], (None, "bid", "cid")) == [False]
    assert merges(QUERIES[0], ("id", "y", "cid")) == [False]


@pytest.mark.parametrize("native", [True, False])
def test_files_that_are_not_sorted_are_refused(tmp_path, native):
    if native and not Engine.native_available():
        pytest.skip("the Rust extension is not installed")
    unsorted = _write(tmp_path / "u.csv", ["id", "x"], [["3", "a"], ["1", "b"], ["2", "c"]])
    sorted_file = _write(tmp_path / "v.csv", ["bid", "y"], [["1", "a"], ["2", "b"], ["3", "c"]])
    for left, right in [(unsorted, sorted_file), (sorted_file, unsorted)]:
        engine = Engine(use_native=native)
        engine.register_file("a", left, ordered_by="id" if left == unsorted else "bid")
        engine.register_file("b", right, ordered_by="bid" if right == sorted_file else "id")
        key_a = "id" if left == unsorted else "bid"
        key_b = "bid" if right == sorted_file else "id"
        with pytest.raises(ValueError, match="not sorted"):
            list(engine.query(f"SELECT a.{key_a}, b.{key_b} FROM a JOIN b ON a.{key_a} = b.{key_b}"))


def test_ordered_by_must_be_a_column(tmp_path):
    path = _write(tmp_path / "t.csv", ["id"], [["1"]])
    with pytest.raises(ValueError, match="Column 'nope' not found"):
        Engine().register_file("t", path, ordered_by="nope")


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-q"]))


CHAIN = ("SELECT f.code, c.id, w.place FROM f LEFT JOIN c ON f.code = c.id "
         "LEFT JOIN w ON c.id = w.id")


def _chain_files(tmp_path):
    f = _write(tmp_path / "f.csv", ["code"], [["1"], ["2"], ["3"]])
    c = _write(tmp_path / "c.csv", ["id"], [["1"], ["3"]])
    w = _write(tmp_path / "w.csv", ["id", "place"], [["3", "Athens"]])
    return f, c, w


@pytest.mark.parametrize("native", [True, False])
def test_a_row_left_unmatched_survives_the_next_join(tmp_path, native):
    """A key from a table that had no match is NULL: LEFT JOIN keeps the row, JOIN drops it."""
    if native and not Engine.native_available():
        pytest.skip("the Rust extension is not installed")
    f, c, w = _chain_files(tmp_path)
    engine = Engine(use_native=native)
    for name, path in (("f", f), ("c", c), ("w", w)):
        engine.register_file(name, path)
    assert [tuple(row.values()) for row in engine.query(CHAIN)] == [
        ("1", "1", None), ("2", None, None), ("3", "3", "Athens")]
    assert [row["code"] for row in engine.query(CHAIN + " WHERE c.id IS NULL")] == ["2"]
    inner = CHAIN.replace("LEFT JOIN w", "JOIN w")
    assert [row["code"] for row in engine.query(inner)] == ["3"]


@pytest.mark.parametrize("how", ["lookup", "mmap", "polars"])
def test_the_other_python_joins_keep_the_unmatched_row_too(tmp_path, how):
    files = importlib.import_module(f"{_PKG}.core.files")
    if how == "polars":
        pytest.importorskip("polars")
    engine = Engine(use_native=False, use_polars=how == "polars")
    for name, path in zip("fcw", _chain_files(tmp_path)):
        described = files.describe_file(path)
        source = lambda d=described: files.read_rows(d["path"], d["columns"], d["delimiter"])
        engine.register(name, source, filename=path if how == "mmap" else None)
    rows = sorted(tuple(row.values()) for row in engine.query(CHAIN))
    assert [row[0] for row in rows] == ["1", "2", "3"]
    assert rows[1][1] is None and rows[2][2] == "Athens"
