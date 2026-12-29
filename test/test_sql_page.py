"""
Tests for the app's SQL page: checking a query, running it through the
Engine, and turning plain language into SQL (with the OpenAI call replaced).

Run with pytest, or directly:  python test/test_sql_page.py
"""

import csv
import io
import json
import sys
from pathlib import Path

# In a checkout the repository folder is the package itself.
_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT.parent) not in sys.path:
    sys.path.insert(0, str(_ROOT.parent))
_PKG = _ROOT.name

import importlib

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("psutil")

Engine = importlib.import_module(_PKG).Engine
sqlrun = importlib.import_module(f"{_PKG}.app.sqlrun")
ask = importlib.import_module(f"{_PKG}.app.ask")
server = importlib.import_module(f"{_PKG}.app.server")
worker = importlib.import_module(f"{_PKG}.app.worker")
jobs = importlib.import_module(f"{_PKG}.app.jobs")


def _write(path, text):
    path.write_text(text, encoding="utf-8", newline="")
    return str(path)


def _tables(tmp_path, modes=None):
    catalog = _write(tmp_path / "catalog.csv",
                     "ean,name,price\n1,Lamp,19.00\n2,Drill,89.00\n3,Kettle,\n4,Hose,12.50\n")
    feed = _write(tmp_path / "feed.csv",
                  "barcode,supplier_price,supplier\n1,19.00,North\n2,95.00,South\n9,5.00,North\n")
    modes = modes or {}
    body = server.QueryBody(tables=[server.TableBody(name="catalog", path=catalog, **modes.get("catalog", {})),
                                    server.TableBody(name="feed", path=feed, **modes.get("feed", {}))])
    return server._tables(body)


JOIN = "SELECT c.ean, c.price, f.supplier_price FROM catalog c JOIN feed f ON c.ean = f.barcode"


def test_check_accepts_a_query_and_names_its_columns(tmp_path):
    tables = _tables(tmp_path)
    verdict = sqlrun.check_query(JOIN + " WHERE c.price != f.supplier_price;", tables)
    assert verdict["columns"] == ["ean", "price", "supplier_price"]
    assert verdict["how"] == ("native" if Engine.native_available() else "python")
    python = sqlrun.check_query(JOIN, tables, {"native": False})
    assert python["how"] == "python" and python["how_label"] == "Python · lookup join"
    assert "engine.register_file(\"catalog\"" in python["code"] and "use_native=False" in python["code"]
    assert [step["title"] for step in python["steps"]] == ["Scan catalog", "JOIN feed", "SELECT"]
    renamed = sqlrun.check_query("SELECT c.ean AS code, c.ean FROM catalog c", tables)
    assert renamed["columns"] == ["code", "ean"]


@pytest.mark.parametrize("sql, said", [
    ("", "Write a query"),
    ("SELEC c.ean FROM catalog c", "Unexpected token"),
    ("SELECT * FROM catalog c", "SELECT * is not supported"),
    ("SELECT ean FROM catalog c", "needs its table in front, for example c.ean"),
    ("SELECT c.nope FROM catalog c", "has no column 'nope'"),
    ("SELECT x.ean FROM catalog c", "no table or alias 'x'"),
    ("SELECT c.ean FROM catalog c WHERE c.name ILIKE 'L%'", "ILIKE is not supported"),
    ("SELECT c.ean FROM catalog c WHERE c.name LIKE '5!%' ESCAPE '!'", "ESCAPE is not supported"),
    ("SELECT c.ean FROM catalog c WHERE c.price BETWEEN 1 AND 2", "BETWEEN is not supported"),
    ("SELECT UPPER(c.name) FROM catalog c", "is not supported by the engine"),
    ("SELECT c.ean FROM catalog c ORDER BY c.ean", "ORDER BY is not supported"),
    ("SELECT c.ean FROM catalog c JOIN feed f ON f.barcode = c.ean", "on the right of the '='"),
    ("SELECT c.ean FROM catalog c JOIN feed f ON c.ean = f.ean", "has no column 'ean'"),
    ("SELECT c.ean FROM catalog c JOIN catalog c ON c.ean = c.ean", "used for two tables"),
    ("SELECT c.ean FROM missing c", "not registered"),
])
def test_check_says_what_to_change(tmp_path, sql, said):
    with pytest.raises(sqlrun.QueryError) as caught:
        sqlrun.check_query(sql, _tables(tmp_path))
    assert said in str(caught.value)


def test_table_names_are_validated(tmp_path):
    path = _write(tmp_path / "t.csv", "a\n1\n")
    for names, said in [(["2fast"], "cannot be a table name"), (["a b"], "cannot be a table name"),
                        (["t", "T"], "Two tables are named")]:
        body = server.QueryBody(tables=[server.TableBody(name=name, path=path) for name in names])
        with pytest.raises(server.HTTPException) as caught:
            server._tables(body)
        assert said in caught.value.detail


def _run(tmp_path, sql, engine, modes=None):
    """Run a query the way a job does and return (messages, rows of the CSV)."""
    tables = _tables(tmp_path, modes)
    output = tmp_path / "out.csv"
    options = engine if isinstance(engine, dict) else {"native": engine != "python"}
    checked = sqlrun.check_query(sql, tables, options)
    spec = {"kind": "sql", "sql": sql, "options": options, "tables": tables, "output": str(output),
            "columns": checked["columns"], "how": checked["how"], "how_label": checked["how_label"]}
    stream = io.StringIO()
    worker.run(spec, stream)
    messages = [json.loads(line) for line in stream.getvalue().splitlines()]
    with open(output, newline="", encoding="utf-8") as handle:
        return messages, list(csv.reader(handle))


@pytest.mark.parametrize("engine", ["rust", "python"])
def test_a_run_reports_progress_and_writes_the_rows(tmp_path, engine):
    messages, written = _run(tmp_path, JOIN + " WHERE c.price != f.supplier_price", engine)
    kinds = [message["type"] for message in messages]
    assert kinds[0] == "start" and kinds[-1] == "done" and set(kinds[1:-1]) == {"tick"}
    assert messages[0]["kind"] == "sql" and messages[0]["columns"] == ["ean", "price", "supplier_price"]
    done = messages[-1]
    assert done["out"] == 1
    expected = "native" if engine == "rust" and Engine.native_available() else "python"
    assert done["how"] == expected
    assert done["how_label"].startswith("Rust" if expected == "native" else "Python")
    assert written == [["ean", "price", "supplier_price"], ["2", "89.00", "95.00"]]
    shown = [row["v"] for message in messages if message["type"] == "tick" for row in message["rows"]]
    assert shown == [["2", "89.00", "95.00"]]


def test_both_engines_write_the_same_file(tmp_path):
    sql = ("SELECT c.ean, c.name, f.supplier FROM catalog c LEFT JOIN feed f ON c.ean = f.barcode "
           "WHERE f.barcode IS NULL OR c.price > 50")
    _, rust = _run(tmp_path, sql, "rust")
    _, python = _run(tmp_path, sql, "python")
    assert rust == python
    assert rust[1:] == [["2", "Drill", "South"], ["3", "Kettle", ""], ["4", "Hose", ""]]  # NULL is an empty cell


def test_run_summary_for_the_runs_table(tmp_path):
    tables = _tables(tmp_path)
    job = jobs.Job("abc", {"kind": "sql", "sql": JOIN, "how": "native", "tables": tables,
                           "options": {"debug": True}})
    summary = jobs.JobManager()._summarize(
        job, {"baseline": 10}, {"elapsed": 2.0, "out": 500, "peak": 99, "how": "native", "how_label": "Rust"}, "done")
    assert summary["kind"] == "sql" and summary["sql"] == JOIN
    assert summary["strategy_label"] == "Rust" and summary["rows_per_sec"] == 250
    assert summary["files"] == ["catalog", "feed"] and summary["options"] == {"debug": True}


SORTED = {"catalog": {"mode": "sorted", "sorted_by": "ean"}, "feed": {"mode": "sorted", "sorted_by": "barcode"}}
LEFT = ("SELECT c.ean, c.name, f.supplier FROM catalog c LEFT JOIN feed f ON c.ean = f.barcode "
        "WHERE f.barcode IS NULL OR c.price > 50")


@pytest.mark.parametrize("modes, options, label", [
    (None, {"native": False}, "Python · lookup join"),
    ({"feed": {"mode": "memory"}}, {}, "Python · lookup join"),
    ({"feed": {"mode": "index"}}, {}, "Python · MMAP join"),
    (SORTED, {"native": False}, "Python · merge join"),
    (SORTED, {}, "Rust merge join"),
    ({"feed": {"mode": "sorted", "sorted_by": "barcode"}}, {"native": False}, "Python · lookup join"),
    ({"feed": {"mode": "sorted", "sorted_by": "barcode"}}, {}, "Rust hash join"),
    (SORTED, {"polars": True}, "Python · Polars join"),
])
def test_every_way_to_read_a_table_returns_the_same_rows(tmp_path, modes, options, label):
    if options.get("polars"):
        pytest.importorskip("polars")
    if label.startswith("Rust") and not Engine.native_available():
        pytest.skip("the Rust extension is not installed")
    checked = sqlrun.check_query(LEFT, _tables(tmp_path, modes), options)
    assert checked["how_label"].startswith(label)
    _, written = _run(tmp_path, LEFT, options, modes)
    assert sorted(written[1:]) == [["2", "Drill", "South"], ["3", "Kettle", ""], ["4", "Hose", ""]]


def test_the_plan_explains_itself(tmp_path):
    python = {"native": False}
    merge = sqlrun.check_query(JOIN, _tables(tmp_path, SORTED), python)
    assert any("side by side" in step["text"] for step in merge["steps"])
    assert 'engine.register_file("feed", ' in merge["code"] and 'ordered_by="barcode"' in merge["code"]
    half = sqlrun.check_query(JOIN, _tables(tmp_path, {"feed": {"mode": "sorted", "sorted_by": "barcode"}}), python)
    assert any("also needs catalog, the first table" in step["text"] for step in half["steps"])
    mixed = sqlrun.check_query(JOIN, _tables(tmp_path, {"feed": {"mode": "index"}}), {})
    assert "Why not Rust" in [step["title"] for step in mixed["steps"]]
    if Engine.native_available():
        rust = sqlrun.check_query(JOIN, _tables(tmp_path, SORTED), {})
        assert rust["how"] == "native" and any("Merge join in Rust" in step["text"] for step in rust["steps"])
    first = sqlrun.check_query(JOIN, _tables(tmp_path), {"first_match_only": True, "native": False})
    assert "first_match_only=True" in first["code"]
    assert any("First match only" in step["text"] for step in first["steps"])


def test_a_table_declared_sorted_must_be_sorted(tmp_path):
    wrong = {"feed": {"mode": "sorted", "sorted_by": "supplier"}}
    with pytest.raises(sqlrun.QueryError, match="is not sorted by 'supplier'"):
        sqlrun.check_query(JOIN, _tables(tmp_path, wrong), {})
    with pytest.raises(sqlrun.QueryError, match="Choose the column"):
        sqlrun.check_query(JOIN, _tables(tmp_path, {"feed": {"mode": "sorted", "sorted_by": "nope"}}), {})


def test_first_match_only_and_debug_log(tmp_path):
    twice = _write(tmp_path / "twice.csv", "barcode,supplier\n1,North\n1,South\n")
    one = _write(tmp_path / "one.csv", "ean\n1\n")
    sql = "SELECT a.ean, b.supplier FROM a JOIN b ON a.ean = b.barcode"
    for options, rows in [({"native": False}, 2), ({"native": False, "first_match_only": True, "debug": True}, 1),
                          ({"first_match_only": True}, 1)]:
        body = server.QueryBody(tables=[server.TableBody(name="a", path=one), server.TableBody(name="b", path=twice)])
        tables = server._tables(body)
        checked = sqlrun.check_query(sql, tables, options)
        stream = io.StringIO()
        worker.run({"kind": "sql", "sql": sql, "options": options, "tables": tables,
                    "output": str(tmp_path / "o.csv"), **{k: checked[k] for k in ("columns", "how", "how_label")}}, stream)
        messages = [json.loads(line) for line in stream.getvalue().splitlines()]
        assert messages[-1]["out"] == rows
        log = [line for message in messages for line in message.get("log", [])]
        assert bool(log) == bool(options.get("debug"))
        if log:
            assert any("LOOKUP JOIN" in line for line in log)


def _answers(monkeypatch, *replies):
    """Replace the OpenAI call; return the list that collects what would be sent."""
    sent = []
    queue = list(replies)

    def fake(messages):
        sent.append([dict(message) for message in messages])
        return queue.pop(0)

    monkeypatch.setattr(ask, "_complete", fake)
    return sent


def test_ask_sends_names_only_and_returns_checked_sql(tmp_path, monkeypatch):
    tables = _tables(tmp_path)
    sent = _answers(monkeypatch, "```sql\n" + JOIN + ";\n```")
    answer = ask.write_sql("prices side by side", tables, lambda sql: sqlrun.check_query(sql, tables))
    assert answer["attempts"] == 1 and answer["check"]["columns"] == ["ean", "price", "supplier_price"]
    assert "JOIN feed" in answer["sql"] and "```" not in answer["sql"]
    prompt = sent[0][1]["content"]
    assert "catalog: ean, name, price" in prompt and "feed: barcode, supplier_price, supplier" in prompt
    assert "prices side by side" in prompt
    everything = json.dumps(sent)
    for cell in ("Lamp", "Drill", "89.00", "North", str(tmp_path)):  # no rows, no paths
        assert cell not in everything


def test_ask_tries_again_with_the_engines_objection(tmp_path, monkeypatch):
    tables = _tables(tmp_path)
    sent = _answers(monkeypatch, "SELECT * FROM catalog", "SELECT c.ean FROM catalog c")
    answer = ask.write_sql("everything", tables, lambda sql: sqlrun.check_query(sql, tables))
    assert answer["attempts"] == 2 and answer["check"]["columns"] == ["ean"]
    assert "SELECT * is not supported" in sent[1][-1]["content"]


def test_ask_gives_up_honestly(tmp_path, monkeypatch):
    tables = _tables(tmp_path)
    _answers(monkeypatch, *["SELECT * FROM catalog"] * 3)
    answer = ask.write_sql("everything", tables, lambda sql: sqlrun.check_query(sql, tables))
    assert answer["check"] is None and "SELECT * is not supported" in answer["problem"]

    _answers(monkeypatch, "CANNOT: the engine has no GROUP BY; list the rows instead")
    with pytest.raises(ask.AskError, match="no GROUP BY"):
        ask.write_sql("count per supplier", tables, lambda sql: sqlrun.check_query(sql, tables))


def test_ask_without_a_key_says_how_to_set_one(monkeypatch):
    monkeypatch.setattr(ask, "_load_env_file", lambda: None)
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    assert ask.settings()["configured"] is False
    with pytest.raises(ask.AskError, match="OPENAI_API_KEY"):
        ask._complete([{"role": "user", "content": "hello"}])


def _unsorted(tmp_path):
    return _write(tmp_path / "feed.csv",
                  'barcode,supplier\n3,North\n1,"Kastro, Ltd"\n,none\n2,South\n1,"two\nlines"\n10,East')


SORTED_ROWS = [["", "none"], ["1", "Kastro, Ltd"], ["1", "two\nlines"], ["10", "East"], ["2", "South"], ["3", "North"]]


@pytest.mark.parametrize("native", [True, False])
def test_sort_file_orders_rows_as_text_and_keeps_ties_in_order(tmp_path, monkeypatch, native):
    files = importlib.import_module(f"{_PKG}.core.files")
    if native:
        sse_native = pytest.importorskip("sse_native")
        if not hasattr(sse_native, "sort_file"):
            pytest.skip("this build of sse_native has no sort_file")
    else:
        monkeypatch.setitem(sys.modules, "sse_native", None)  # import fails: the Python sort runs
    done = files.sort_file(_unsorted(tmp_path), "barcode")
    assert done["engine"] == ("rust" if native else "python") and done["rows"] == 6
    assert done["path"].endswith("feed.sorted_by_barcode.csv")
    with open(done["path"], newline="", encoding="utf-8") as handle:
        assert list(csv.reader(handle)) == [["barcode", "supplier"]] + SORTED_ROWS
    with pytest.raises(ValueError, match="Column 'nope' not found"):
        files.sort_file(_unsorted(tmp_path), "nope")
    with pytest.raises(ValueError, match="cannot replace"):
        files.sort_file(_unsorted(tmp_path), "barcode", out_path=str(tmp_path / "feed.csv"))


def test_the_app_sorts_a_copy_so_merge_join_can_run(tmp_path, monkeypatch):
    monkeypatch.setenv("SSE_APP_HOME", str(tmp_path / "home"))
    catalog = _write(tmp_path / "catalog.csv", "ean,name\n1,Lamp\n2,Drill\n3,Kettle\n")
    feed = _unsorted(tmp_path)
    sql = "SELECT c.ean, f.supplier FROM catalog c JOIN feed f ON c.ean = f.barcode"

    def tables(feed_path):
        return server._tables(server.QueryBody(tables=[
            server.TableBody(name="catalog", path=catalog, mode="sorted", sorted_by="ean"),
            server.TableBody(name="feed", path=feed_path, mode="sorted", sorted_by="barcode")]))

    with pytest.raises(sqlrun.QueryError, match="Sort a copy by this column"):
        sqlrun.check_query(sql, tables(feed), {})
    done = server.api_sort(server.SortBody(path=feed, column="barcode"))
    assert done["rows"] == 6 and done["info"]["columns"] == ["barcode", "supplier"]
    checked = sqlrun.check_query(sql, tables(done["path"]), {"native": False})
    assert checked["how_label"] == "Python · merge join"
    engine = sqlrun.make_engine(tables(done["path"]), {})
    assert [tuple(row.values()) for row in engine.query(sql)] == [
        ("1", "Kastro, Ltd"), ("1", "two\nlines"), ("2", "South"), ("3", "North")]


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-q"]))


# ------------------------------------------------------------------ wizard

def test_an_excel_sheet_is_a_table_and_the_code_names_the_sheet(tmp_path, monkeypatch):
    openpyxl = pytest.importorskip("openpyxl")
    monkeypatch.setenv("SSE_APP_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("SSE_CACHE_DIR", str(tmp_path / "cache"))
    book = openpyxl.Workbook()
    book.active.title = "Products"
    for row in (["ean", "name", "price"], ["1", "Lamp", 19.9], ["2", "Drill", 120]):
        book.active.append(row)
    feed = book.create_sheet("Feed")
    for row in (["barcode", "supplier_price"], ["2", 99.5], ["1", 19.9]):
        feed.append(row)
    path = str(tmp_path / "shop.xlsx")
    book.save(path)

    first = server.api_inspect(server.PathBody(path=path))
    assert (first["format"], first["sheet"], first["sheets"]) == ("excel", "Products", ["Products", "Feed"])
    assert first["columns"] == ["ean", "name", "price"] and first["sample"][0] == ["1", "Lamp", "19.9"]
    second = server.api_inspect(server.PathBody(path=path, sheet="Feed"))
    assert second["columns"] == ["barcode", "supplier_price"]

    body = server.QueryBody(
        tables=[server.TableBody(name="products", path=path), server.TableBody(name="feed", path=path, sheet="Feed")],
        sql="SELECT products.ean, feed.supplier_price FROM products JOIN feed ON products.ean = feed.barcode "
            "WHERE products.price != feed.supplier_price")
    checked = server.api_query_check(body)
    assert checked["ok"], checked
    assert 'engine.register_file("feed", ' in checked["code"] and 'shop.xlsx", sheet="Feed")' in checked["code"]
    engine = sqlrun.make_engine(server._tables(body), {})
    assert list(engine.query(body.sql)) == [{"ean": "2", "supplier_price": "99.5"}]


def test_the_wizard_is_told_which_columns_belong_together(tmp_path):
    catalog = _write(tmp_path / "catalog.csv", "ean,name,price\n" + "".join(f"52000{i:04d},P{i},{i}.50\n" for i in range(60)))
    feed = _write(tmp_path / "feed.csv", "supplier_price,barcode\n" + "".join(f"{i}.75,52000{i:04d}\n" for i in range(60)))
    answer = server.api_suggest(server.SuggestBody(tables=[server.PathBody(path=catalog), server.PathBody(path=feed)]))
    assert answer["matches"][0]["key"]["a"] == "ean" and answer["matches"][0]["key"]["b"] == "barcode"
    assert {"a": "price", "b": "supplier_price"} in answer["matches"][0]["pairs"]
    assert server.api_suggest(server.SuggestBody(tables=[server.PathBody(path=catalog)])) ["matches"] == []


def test_columns_are_matched_between_every_pair_of_files(tmp_path):
    rows = range(60)
    catalog = _write(tmp_path / "catalog.csv", "ean,price,stock\n" + "".join(f"52000{i:04d},{i}.50,{i}\n" for i in rows))
    feed = _write(tmp_path / "feed.csv", "barcode,supplier_price,qty\n" + "".join(f"52000{i:04d},{i}.75,{i}\n" for i in rows))
    stock = _write(tmp_path / "stock.csv", "ean,quantity\n" + "".join(f"52000{i:04d},{i + 1}\n" for i in rows))
    answer = server.api_suggest(server.SuggestBody(tables=[server.PathBody(path=p) for p in (catalog, feed, stock)]))
    assert [match["key"]["b"] for match in answer["matches"]] == ["barcode", "ean"]
    assert answer["others"] == [{"left": 1, "right": 2, "pairs": [{"a": "qty", "b": "quantity"}]}]


def test_sample_files_for_two_three_or_four(tmp_path, monkeypatch):
    monkeypatch.setenv("SSE_APP_HOME", str(tmp_path / "home"))
    assert [f["name"] for f in server.api_demo(server.DemoBody(rows=1000))["files"]] == ["catalog", "feed"]
    demo = server.api_demo(server.DemoBody(rows=1000, files=4))
    assert [f["name"] for f in demo["files"]] == ["catalog", "feed", "warehouse", "webshop"]
    body = server.QueryBody(tables=[server.TableBody(name=f["name"], path=f["path"]) for f in demo["files"]])
    engine = sqlrun.make_engine(server._tables(body), {})

    def count(sql):
        return sum(1 for _ in engine.query(sql))

    assert count("SELECT catalog.ean FROM catalog LEFT JOIN warehouse ON catalog.ean = warehouse.ean "
                 "WHERE warehouse.ean IS NULL") == 50                       # 5% never counted
    assert count("SELECT catalog.ean FROM catalog JOIN warehouse ON catalog.ean = warehouse.ean "
                 "WHERE catalog.stock != warehouse.on_hand") == 57          # the count disagrees
    assert count("SELECT webshop.ean FROM webshop LEFT JOIN catalog ON webshop.ean = catalog.ean "
                 "WHERE catalog.ean IS NULL") == 10                         # only on the web shop
    assert count("SELECT catalog.ean FROM catalog JOIN feed ON catalog.ean = feed.barcode "
                 "JOIN warehouse ON catalog.ean = warehouse.ean JOIN webshop ON catalog.ean = webshop.ean") > 700
    guess = server.api_suggest(server.SuggestBody(tables=[server.PathBody(path=f["path"]) for f in demo["files"]]))
    assert [match["key"]["b"] for match in guess["matches"]] == ["barcode", "ean", "ean"]
    assert {"a": "stock", "b": "on_hand"} in guess["matches"][1]["pairs"]
    assert {"a": "price", "b": "web_price"} in guess["matches"][2]["pairs"]
    with pytest.raises(Exception, match="2, 3 or 4"):
        server.api_demo(server.DemoBody(rows=1000, files=7))
