"""
Tests for the file index join, the WHERE handling around joins, and the
File Compare app's query building.

Run with pytest, or directly:  python test/test_file_compare.py
"""

import csv
import json
import sys
from pathlib import Path

# In a checkout the repository folder is the package itself.
_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT.parent) not in sys.path:
    sys.path.insert(0, str(_ROOT.parent))
_PKG = _ROOT.name

import importlib

Engine = importlib.import_module(_PKG).Engine
file_index = importlib.import_module(f"{_PKG}.storage.file_index")
FilePositionIndex = file_index.FilePositionIndex


def _write(path, text):
    path.write_text(text, encoding="utf-8", newline="")
    return str(path)


def _engine(rows_a, rows_b, **register_b):
    engine = Engine()
    engine.register("a", lambda: iter([dict(r) for r in rows_a]))
    engine.register("b", lambda: iter([dict(r) for r in rows_b]), **register_b)
    return engine


A = [{"ean": "1", "price": "10"}, {"ean": "2", "price": "20"}, {"ean": "3", "price": "30"}]
B = [{"barcode": "1", "cost": "10"}, {"barcode": "2", "cost": "25"}]


# ----------------------------------------------------------- engine fixes

def test_where_on_joined_table_is_applied():
    rows = list(_engine(A, B).query(
        "SELECT a.ean, b.cost FROM a JOIN b ON a.ean = b.barcode WHERE b.cost = '25'"))
    assert rows == [{"ean": "2", "cost": "25"}]


def test_left_join_is_null_finds_unmatched_rows():
    rows = list(_engine(A, B).query(
        "SELECT a.ean FROM a LEFT JOIN b ON a.ean = b.barcode WHERE b.barcode IS NULL"))
    assert rows == [{"ean": "3"}]


def test_aliased_column_from_unmatched_side_is_null():
    rows = list(_engine(A, B).query(
        'SELECT a.ean AS k, b.cost AS c FROM a LEFT JOIN b ON a.ean = b.barcode'))
    assert rows[-1] == {"k": "3", "c": None}


def test_number_literal_matches_text_value():
    rows = list(_engine(A, B).query(
        "SELECT a.ean FROM a JOIN b ON a.ean = b.barcode WHERE b.cost = 25"))
    assert rows == [{"ean": "2"}]


# -------------------------------------------------------------- file index

def test_csv_index_reads_rows_back(tmp_path):
    path = _write(tmp_path / "b.csv", "barcode,title,cost\r\n1,Lamp,10\r\n2,Kettle,25\r\n")
    index = FilePositionIndex(path, "barcode")
    assert len(index) == 2
    assert index.get_rows("2") == [{"barcode": "2", "title": "Kettle", "cost": "25"}]
    assert index.get_rows("9") == []
    assert index.get_rows(2, required_columns={"cost"}) == [{"cost": "25"}]
    index.close()


def test_csv_index_handles_quotes_newlines_and_duplicates(tmp_path):
    path = _write(tmp_path / "b.csv",
                  'id;note;qty\n'
                  'k1;"semi;colon";1\n'
                  'k2;"two\nlines";2\n'
                  'k1;plain;3\n'
                  ';no key;4\n'
                  'k3;last')
    index = FilePositionIndex(path, "id")
    assert index.delimiter == ";"
    assert len(index) == 4
    assert index.get_rows("k1") == [
        {"id": "k1", "note": "semi;colon", "qty": "1"},
        {"id": "k1", "note": "plain", "qty": "3"},
    ]
    assert index.get_rows("k2") == [{"id": "k2", "note": "two\nlines", "qty": "2"}]
    assert index.get_rows("k3") == [{"id": "k3", "note": "last", "qty": None}]
    index.close()


def test_jsonl_index_matches_numbers_as_text(tmp_path):
    path = _write(tmp_path / "b.jsonl", '{"id": 7, "v": "x"}\n\n{"id": "8", "v": "y"}\n{"v": "no id"}\n')
    index = FilePositionIndex(path, "id")
    assert len(index) == 2
    assert index.get_rows("7") == [{"id": 7, "v": "x"}]
    assert index.get_rows(8) == [{"id": "8", "v": "y"}]
    index.close()


def test_index_grows_past_its_first_estimate(tmp_path):
    # One long first record makes the row estimate far too low.
    lines = ["id,pad", "0," + "x" * 300_000] + [f"{i}," for i in range(1, 5001)]
    path = _write(tmp_path / "b.csv", "\n".join(lines) + "\n")
    index = FilePositionIndex(path, "id")
    assert len(index) == 5001
    assert index.get_rows("4999") == [{"id": "4999", "pad": ""}]
    assert index.get_rows("0")[0]["pad"] == "x" * 300_000
    index.close()


def test_missing_key_column_is_reported(tmp_path):
    path = _write(tmp_path / "b.csv", "a,b\n1,2\n")
    try:
        FilePositionIndex(path, "nope")
    except KeyError as exc:
        assert "nope" in str(exc)
    else:
        raise AssertionError("expected KeyError")


def test_engine_joins_through_csv_file_index(tmp_path):
    path = _write(tmp_path / "b.csv", "barcode,cost\n1,10\n2,25\n")
    progress = []
    engine = _engine(A, [], filename=path, on_index_progress=lambda *args: progress.append(args))
    rows = list(engine.query("SELECT a.ean, b.cost FROM a JOIN b ON a.ean = b.barcode"))
    assert rows == [{"ean": "1", "cost": "10"}, {"ean": "2", "cost": "25"}]
    assert progress and progress[-1][0] == 2

    engine = _engine(A, [], filename=path)
    missing = list(engine.query(
        "SELECT a.ean FROM a LEFT JOIN b ON a.ean = b.barcode WHERE b.barcode IS NULL"))
    assert missing == [{"ean": "3"}]


# --------------------------------------------------------------------- app

def test_app_builds_the_four_queries():
    worker = importlib.import_module(f"{_PKG}.app.worker")
    spec = {
        "a": {"key": "ean", "columns": ["ean", "my price"]},
        "b": {"key": "barcode", "columns": ["barcode", "cost"]},
        "pairs": [{"a": "my price", "b": "cost"}],
    }
    matches = worker.build_query(dict(spec, mode="matches"))
    assert [c["alias"] for c in matches["columns"]] == ["A.ean", "A.my price", "B.cost"]
    assert 'JOIN b ON a."ean" = b."barcode"' in matches["sql"]

    only_a = worker.build_query(dict(spec, mode="only_a"))
    assert only_a["sql"].endswith('WHERE b."barcode" IS NULL')
    only_b = worker.build_query(dict(spec, mode="only_b"))
    assert "FROM b\nLEFT JOIN a" in only_b["sql"]

    differ = worker.build_query(dict(spec, mode="differ"))
    assert [c["alias"] for c in differ["columns"]] == ["A.ean", "A.my price", "B.cost"]

    assert worker.values_equal("10.50", "10.5")
    assert worker.values_equal(None, " ")
    assert not worker.values_equal("10.5", "10.6")
    assert not worker.values_equal("abc", "abd")


def test_app_worker_end_to_end(tmp_path):
    worker = importlib.import_module(f"{_PKG}.app.worker")
    a = _write(tmp_path / "a.csv", "ean,price\n1,10\n2,20\n3,30\n")
    b = _write(tmp_path / "b.jsonl", '{"barcode": 1, "cost": 10.0}\n{"barcode": 2, "cost": 25}\n{"barcode": 9, "cost": 1}\n')
    expected = {"matches": 2, "only_a": 1, "only_b": 1, "differ": 1}

    class Sink:
        def __init__(self):
            self.events = []

        def write(self, text):
            self.events.append(json.loads(text))

        def flush(self):
            pass

    for strategy in ("index", "memory"):
        for mode, count in expected.items():
            sink = Sink()
            output = tmp_path / f"{mode}-{strategy}.csv"
            worker.run({
                "mode": mode, "strategy": strategy, "output": str(output),
                "pairs": [{"a": "price", "b": "cost"}],
                "a": {"path": a, "data_path": a, "key": "ean", "columns": ["ean", "price"]},
                "b": {"path": b, "data_path": b, "key": "barcode", "columns": ["barcode", "cost"]},
            }, sink)
            done = sink.events[-1]
            assert done["type"] == "done", (mode, strategy, done)
            assert done["out"] == count, (mode, strategy, done)
            assert len(output.read_text(encoding="utf-8").splitlines()) == count + 1


def test_merge_joins_agree_on_sorted_files(tmp_path):
    """Python and Rust merge joins write the same file, duplicates and quoting included."""
    worker = importlib.import_module(f"{_PKG}.app.worker")
    a = _write(tmp_path / "a.csv",
               'ean,name,price\n1,"Lamp, small",10\n2,Kettle,20\n2,Kettle B,21\n,No key,1\n3,Hose,30\n5,Drill,50\n')
    b = _write(tmp_path / "b.csv",
               'barcode;cost\n1;10.0\n2;25\n2;20\n4;7\n5;50\n')
    expected = {"matches": 6, "only_a": 1, "only_b": 1, "differ": 3}
    strategies = ["merge"]
    try:
        import sse_native  # noqa: F401
        strategies += ["merge_rust", "merge_rust_1"]
    except ImportError:
        pass

    class Sink:
        def __init__(self):
            self.events = []

        def write(self, text):
            self.events.append(json.loads(text))

        def flush(self):
            pass

    for mode, count in expected.items():
        written = []
        for strategy in strategies:
            sink = Sink()
            output = tmp_path / f"{mode}-{strategy}.csv"
            worker.run({
                "mode": mode, "strategy": strategy, "output": str(output),
                "pairs": [{"a": "price", "b": "cost"}],
                "a": {"path": a, "data_path": a, "key": "ean", "columns": ["ean", "name", "price"]},
                "b": {"path": b, "data_path": b, "key": "barcode", "columns": ["barcode", "cost"]},
            }, sink)
            done = sink.events[-1]
            assert done["type"] == "done" and done["out"] == count, (mode, strategy, done)
            written.append(output.read_bytes())
        assert all(w == written[0] for w in written), mode

    # An unsorted file is refused with the same message by both.
    c = _write(tmp_path / "c.csv", "barcode;cost\n3;1\n1;2\n")
    for strategy in strategies:
        try:
            worker.run({
                "mode": "matches", "strategy": strategy, "output": str(tmp_path / "x.csv"), "pairs": [],
                "a": {"path": a, "data_path": a, "key": "ean", "columns": ["ean"]},
                "b": {"path": c, "data_path": c, "key": "barcode", "columns": ["barcode"]},
            }, Sink())
        except ValueError as exc:
            assert "not sorted" in str(exc), strategy
        else:
            raise AssertionError(f"{strategy} accepted an unsorted file")


def test_rust_merge_join_threads_agree(tmp_path):
    """All cores and one thread write the same bytes, on files big enough to be split."""
    try:
        import sse_native
    except ImportError:
        return  # the native extension is optional

    notes = ["plain", "has, comma", "two\nlines", 'say "hi"', "", "x" * 60]
    a, b = tmp_path / "a.csv", tmp_path / "b.csv"
    with open(a, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["id", "note", "v"])
        for i in range(260_000):
            w.writerow([f"k{i // 3:07d}" if i % 97 else "", notes[i % 6], i % 50])
    with open(b, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, delimiter=";")
        w.writerow(["id", "w", "memo"])
        for i in range(220_000):
            w.writerow([f"k{i // 2:07d}", (i * 7) % 50, notes[(i * 5) % 6]])
    assert a.stat().st_size + b.stat().st_size > 8 << 20

    for mode in ("matches", "only_a", "only_b", "differ"):
        if mode == "matches":
            columns = [("A", "id"), ("A", "note"), ("A", "v"), ("B", "w"), ("B", "memo")]
        elif mode == "only_a":
            columns = [("A", "id"), ("A", "note"), ("A", "v")]
        elif mode == "only_b":
            columns = [("B", "id"), ("B", "w"), ("B", "memo")]
        else:
            columns = [("A", "id"), ("A", "v"), ("B", "w")]
        header = [f"{side}.{name}" for side, name in columns]
        pairs = [(1, 2)] if mode == "differ" else []
        results = {}
        for threads in (1, 4):
            out = tmp_path / f"{mode}-{threads}.csv"
            result = sse_native.merge_join(str(a), str(b), "id", "id", mode, str(out), header, columns,
                                           pairs, delimiter_b=";", threads=threads)
            assert result["threads"] == threads and result["fallback"] is None, (mode, result)
            results[threads] = (result["out"], result["joined"], out.read_bytes())
        assert results[1] == results[4], mode
        assert results[1][0] > 0 or mode == "only_a", mode


def test_bare_quote_in_unquoted_field_is_ordinary_text(tmp_path):
    """`5" pipe` is one field on one line; it must not swallow the next line."""
    sources = importlib.import_module(f"{_PKG}.app.sources")
    path = _write(tmp_path / "b.csv", 'id,size\nk1,5" pipe\nk2,"quoted\nacross lines"\nk3,7" duct\n')
    rows = list(sources.iter_rows(path))
    assert [r["id"] for r in rows] == ["k1", "k2", "k3"]
    assert rows[0]["size"] == '5" pipe' and rows[1]["size"] == "quoted\nacross lines"

    index = FilePositionIndex(path, "id")
    assert len(index) == 3
    assert index.get_rows("k3") == [{"id": "k3", "size": '7" duct'}]
    assert index.get_rows("k2") == [{"id": "k2", "size": "quoted\nacross lines"}]
    index.close()


def test_file_index_joins_agree_on_unsorted_files(tmp_path):
    """Python and Rust file index joins write the same file for every question."""
    worker = importlib.import_module(f"{_PKG}.app.worker")
    strategies = ["index"]
    try:
        import sse_native  # noqa: F401
        strategies.append("index_rust")
    except ImportError:
        pass

    notes = ["plain", "has, comma", "two\nlines", 'say "hi"', "", '5" pipe']
    rows_a = [[f"k{(i * 7919) % 3000 // 3:04d}" if i % 97 else "", notes[i % 6], i % 50] for i in range(3000)]
    rows_b = [[f" k{(i * 104729) % 2600 // 2:04d} " if i % 89 else " ", (i * 7) % 50, notes[(i * 5) % 6]]
              for i in range(2600)]
    a, b = tmp_path / "a.csv", tmp_path / "b.csv"
    with open(a, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["id", "note", "v"])
        w.writerows(rows_a)
    with open(b, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, delimiter=";")
        w.writerow(["id", "w", "memo"])
        w.writerows(rows_b)

    class Sink:
        def __init__(self):
            self.events = []

        def write(self, text):
            self.events.append(json.loads(text))

        def flush(self):
            pass

    for mode in ("matches", "only_a", "only_b", "differ"):
        written = []
        for strategy in strategies:
            sink = Sink()
            output = tmp_path / f"{mode}-{strategy}.csv"
            worker.run({
                "mode": mode, "strategy": strategy, "output": str(output),
                "pairs": [{"a": "v", "b": "w"}],
                "a": {"path": str(a), "data_path": str(a), "key": "id", "columns": ["id", "note", "v"]},
                "b": {"path": str(b), "data_path": str(b), "key": "id", "columns": ["id", "w", "memo"]},
            }, sink)
            done = sink.events[-1]
            assert done["type"] == "done" and done["out"] > 0, (mode, strategy, done)
            phases = {e["phase"] for e in sink.events if e["type"] == "tick"}
            assert {"indexing", "joining"} <= phases, (mode, strategy, phases)
            written.append((done["out"], done["joined"], output.read_bytes()))
        assert all(w == written[0] for w in written), mode


def test_more_than_two_files_are_compared_in_steps(tmp_path):
    """Four files, every join strategy, checked against an answer worked out in plain Python."""
    import io
    import itertools

    worker = importlib.import_module(f"{_PKG}.app.worker")
    strategies = ["index", "memory", "merge"]
    try:
        import sse_native  # noqa: F401
        strategies += ["index_rust", "merge_rust", "merge_rust_1"]
    except ImportError:
        pass  # the native extension is optional

    count = 400
    tables = [
        [(f"{i:05d}", f"n{i}", i % 50) for i in range(count) if i % 11],
        [(f"{i:05d}", i % 50 if i % 7 else i % 50 + 1, "s") for i in range(count) if i % 5],
        sorted([(f"{i:05d}", f"t{i}", i % 50 if i % 13 else 99) for i in range(count) if i % 3]
               + [("00100", "again", 1)]),  # a key that repeats
        [(f"{i:05d}", "x") for i in range(0, count, 2)],
    ]
    headers = [["id", "name", "price"], ["code", "price", "sup"], ["id", "title", "cost"], ["k", "flag"]]
    files = []
    for position, (header, rows) in enumerate(zip(headers, tables)):
        path = tmp_path / f"f{position}.csv"
        with open(path, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(header)
            writer.writerows(rows)
        files.append({"path": str(path), "data_path": str(path), "key": header[0], "columns": header})

    by_key = []
    for rows in tables:
        index = {}
        for row in rows:
            index.setdefault(row[0], []).append(row)
        by_key.append(index)

    def expected(mode, target):
        result = []
        if mode == "only":
            others = set().union(*[set(index) for i, index in enumerate(by_key) if i != target])
            return sorted([str(v) for v in row] for row in tables[target] if row[0] not in others)
        for a in tables[0]:
            if not all(a[0] in index for index in by_key[1:]):
                continue
            for b, c, d in itertools.product(*[index[a[0]] for index in by_key[1:]]):
                if mode == "matches":
                    result.append([str(v) for v in a + b[1:] + c[1:] + d[1:]])
                elif not worker.values_equal(a[2], b[1]) or not worker.values_equal(a[2], c[2]):
                    result.append([a[0], str(a[2]), str(b[1]), str(c[2])])
        return sorted(result)

    pairs = [{"a": "price", "file": 1, "b": "price"}, {"a": "price", "file": 2, "b": "cost"}]
    for mode, target in [("matches", 0), ("only", 0), ("only", 2), ("only", 3), ("differ", 0)]:
        want = expected(mode, target)
        assert want, (mode, target)
        for strategy in strategies:
            output = tmp_path / f"out-{mode}-{target}-{strategy}.csv"
            messages = io.StringIO()
            worker.run({"files": files, "mode": mode, "target": target, "strategy": strategy,
                        "output": str(output), "pairs": pairs if mode == "differ" else []}, messages)
            events = [json.loads(line) for line in messages.getvalue().splitlines()]
            kinds = [e["type"] for e in events if e["type"] != "tick"]
            assert kinds == ["start", "step", "step", "done"], (mode, strategy, kinds)
            with open(output, newline="", encoding="utf-8") as f:
                rows = list(csv.reader(f))
            assert sorted(rows[1:]) == want, (mode, target, strategy)
            assert events[-1]["out"] == len(want), (mode, target, strategy)
            assert rows[0] == [c["alias"] for c in events[0]["columns"]], (mode, strategy)
            assert not list(tmp_path.glob("*.step*")), "an intermediate file was left behind"


def test_app_accepts_two_or_more_files(tmp_path):
    """The request for two files still produces the two-file run; three produce a plan in steps."""
    server = importlib.import_module(f"{_PKG}.app.server")
    paths = [
        _write(tmp_path / "a.csv", "ean,price\n1,10\n2,20\n"),
        _write(tmp_path / "b.csv", "barcode,cost\n1,10\n2,25\n"),
        _write(tmp_path / "c.csv", "code,rrp\n1,10\n3,30\n"),
    ]
    sides = [server.SideBody(path=p, key=k) for p, k in zip(paths, ["ean", "barcode", "code"])]

    two = server._spec(server.JobBody(files=sides[:2], mode="only", target=1))
    assert two["mode"] == "only_b" and "files" not in two and two["mode_label"] == "Rows only in B"
    legacy = server._spec(server.JobBody(a=sides[0], b=sides[1], mode="only_a"))
    assert legacy["mode"] == "only_a" and legacy["a"]["key"] == "ean"

    three = server._spec(server.JobBody(files=sides, mode="differ",
                                        pairs=[server.PairBody(a="price", file=2, b="rrp")]))
    assert three["mode_label"] == "Values that differ" and len(three["files"]) == 3
    sql = server.api_sql(server.JobBody(files=sides, mode="only", target=2))["sql"]
    assert "FROM c" in sql and sql.count("LEFT JOIN") == 2 and sql.count("IS NULL") == 2

    for body, fragment in [
        (dict(files=sides[:1], mode="matches"), "at least two"),
        (dict(files=sides, mode="matches", strategy="duckdb"), "two files"),
        (dict(files=sides, mode="only", target=5), "which file"),
        (dict(files=sides, mode="differ", pairs=[server.PairBody(a="price", file=3, b="rrp")]), "not in the comparison"),
    ]:
        try:
            server._spec(server.JobBody(**body))
        except server.HTTPException as exc:
            assert fragment in exc.detail, exc.detail
        else:
            raise AssertionError(f"accepted: {body}")


if __name__ == "__main__":
    import tempfile

    failed = 0
    for name, fn in sorted(globals().items()):
        if not name.startswith("test_") or not callable(fn):
            continue
        try:
            if fn.__code__.co_argcount:
                with tempfile.TemporaryDirectory() as folder:
                    fn(Path(folder))
            else:
                fn()
            print(f"[OK]   {name}")
        except Exception as exc:
            failed += 1
            print(f"[FAIL] {name}: {type(exc).__name__}: {exc}")
    print(f"\n{'All tests passed' if not failed else str(failed) + ' failed'}")
    sys.exit(1 if failed else 0)
