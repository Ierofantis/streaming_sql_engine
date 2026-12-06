"""
Local HTTP server for the app: SQL over files, run by the streaming SQL engine.
"""

import json
import subprocess
from contextlib import asynccontextmanager
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from . import ask
from .demo import generate_demo
from .jobs import JobManager
from .sqlrun import MAX_TABLES, TABLE_MODES, TABLE_NAME, QueryError, check_query
from .sources import app_dir, inspect_file, suggest_mapping

STATIC = Path(__file__).parent / "static"
LOCAL_HOSTS = {"127.0.0.1", "localhost", "[::1]"}

jobs = JobManager()


@asynccontextmanager
async def _lifespan(_app):
    yield
    jobs.shutdown()  # stop a comparison that is still running


# A local tool sends no telemetry, whatever OpenTelemetry settings the shell carries.
app = FastAPI(
    title="streaming-sql-engine",
    docs_url=None,
    redoc_url=None,
    lifespan=_lifespan,
    telemetry={"tracing": False, "metrics": False, "logs": False},
)
_files: Dict[str, Dict[str, Any]] = {}


@app.middleware("http")
async def local_only(request: Request, call_next):
    """Refuse requests that another website or another host name sends to this server."""
    host = (request.headers.get("host") or "").rsplit(":", 1)[0]
    origin = request.headers.get("origin")
    if host not in LOCAL_HOSTS:
        return JSONResponse({"detail": "This server only answers on localhost."}, status_code=403)
    if origin:
        origin_host = origin.split("://", 1)[-1].rsplit(":", 1)[0]
        if origin_host not in LOCAL_HOSTS:
            return JSONResponse({"detail": "Cross-site requests are not allowed."}, status_code=403)
    response = await call_next(request)
    if request.url.path.startswith("/static/"):
        response.headers["Cache-Control"] = "no-cache"  # a page from an older version must not keep its script
    return response


class PathBody(BaseModel):
    path: str
    sheet: str = ""           # for an Excel workbook; the first sheet when empty


class SortBody(BaseModel):
    path: str
    column: str


class DemoBody(BaseModel):
    rows: int = 200_000
    sorted: bool = False
    files: int = 2            # 2 to 4 sample files


def _info(path: str, sheet: str = "") -> Dict[str, Any]:
    try:
        info = inspect_file(path, sheet or None)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except OSError as exc:
        raise HTTPException(status_code=400, detail=f"Could not read {path}: {exc.strerror or exc}")
    _files[f"{info['path']}|{info['sheet'] or ''}"] = info
    return info


def _public(info: Dict[str, Any]) -> Dict[str, Any]:
    return {k: v for k, v in info.items() if not k.startswith("_")}


@app.post("/api/inspect")
def api_inspect(body: PathBody):
    return _public(_info(body.path, body.sheet))


@app.post("/api/pick")
def api_pick():
    """Open the operating system's file dialog on this machine and return the chosen paths."""
    script = (
        "import json, tkinter, tkinter.filedialog as fd\n"
        "root = tkinter.Tk(); root.withdraw(); root.attributes('-topmost', True)\n"
        "print(json.dumps(list(fd.askopenfilenames(title='Choose one or more files', filetypes=["
        "('Excel and CSV files', '*.xlsx *.xlsm *.xlsb *.xls *.ods *.csv *.tsv *.txt'), "
        "('All files', '*.*')]))))\n"
    )
    try:
        result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=600)
    except subprocess.TimeoutExpired:
        return {"path": "", "paths": []}
    if result.returncode != 0:
        raise HTTPException(status_code=501, detail="The file dialog is not available here. Paste the file path instead.")
    try:
        paths = [str(path) for path in json.loads(result.stdout.strip() or "[]")]
    except ValueError:
        paths = []
    return {"path": paths[0] if paths else "", "paths": paths}


@app.post("/api/sort")
def api_sort(body: SortBody):
    """Write a copy of a file sorted by one column (the library's sort_file) and describe it."""
    from ..core.files import sort_file

    info = _info(body.path)
    if info["format"] == "jsonl":
        raise HTTPException(status_code=400, detail="Sorting is available for CSV, TSV and Excel files, not JSONL.")
    if body.column not in info["columns"]:
        raise HTTPException(status_code=400, detail=f"The file has no column '{body.column}'.")
    source = Path(info["data_path"])
    safe = "".join(c if c.isalnum() or c in "-_" else "_" for c in body.column)
    target = app_dir("sorted") / f"{source.stem}.sorted_by_{safe}{source.suffix or '.csv'}"
    started = time.perf_counter()
    try:
        done = sort_file(str(source), body.column, str(target), info["delimiter"])
    except (ValueError, OSError) as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    return {"path": done["path"], "rows": done["rows"], "engine": done["engine"],
            "seconds": round(time.perf_counter() - started, 2), "info": _public(_info(done["path"]))}


@app.post("/api/demo")
def api_demo(body: DemoBody):
    if not 1_000 <= body.rows <= 20_000_000:
        raise HTTPException(status_code=400, detail="Choose between 1,000 and 20,000,000 rows.")
    if not 2 <= body.files <= 4:
        raise HTTPException(status_code=400, detail="Choose 2, 3 or 4 sample files.")
    return generate_demo(body.rows, body.sorted, body.files)


def _job(job_id: str):
    job = jobs.jobs.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="That run no longer exists. Start it again.")
    return job


@app.get("/api/jobs/{job_id}/events")
def api_events(job_id: str):
    job = _job(job_id)

    def stream():
        sent = 0
        last_beat = time.time()
        while True:
            with job.lock:
                batch = job.events[sent:]
            for event in batch:
                yield f"data: {json.dumps(event, ensure_ascii=False)}\n\n"
            sent += len(batch)
            if batch and batch[-1].get("type") in ("done", "error", "cancelled"):
                return
            if job.state != "running" and not batch:
                # Finished, and the closing event has not been appended yet.
                if job.process and job.process.poll() is not None and time.time() - last_beat > 5:
                    return
            if time.time() - last_beat > 10:
                last_beat = time.time()
                yield ": keep-alive\n\n"
            time.sleep(0.1)

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@app.post("/api/jobs/{job_id}/cancel")
def api_cancel(job_id: str):
    _job(job_id)
    return {"cancelled": jobs.cancel(job_id)}


@app.get("/api/jobs/{job_id}/download")
def api_download(job_id: str):
    job = _job(job_id)
    output = Path(job.spec["output"])
    if not output.exists():
        raise HTTPException(status_code=404, detail="This run has no result file.")
    return FileResponse(output, media_type="text/csv", filename=f"query-{job.id}.csv")


@app.get("/api/runs")
def api_runs():
    running = jobs.running()
    return {"runs": jobs.history, "running": running.id if running else None}


# ------------------------------------------------------------------ SQL page

class TableBody(BaseModel):
    name: str
    path: str
    sheet: str = ""           # for an Excel workbook; the first sheet when empty
    mode: str = "file"        # file, memory, sorted or index: how the table is registered
    sorted_by: str = ""       # for "sorted": the column the file is sorted by


class OptionsBody(BaseModel):
    native: bool = True             # Engine(use_native=...)
    threads: int = 0                # engine.native_threads; 0 is every core
    polars: bool = False            # Engine(use_polars=...)
    first_match_only: bool = False  # Engine(first_match_only=...)
    debug: bool = False             # Engine(debug=...)


class QueryBody(BaseModel):
    tables: List[TableBody]
    sql: str = ""
    options: OptionsBody = OptionsBody()
    question: str = ""


def _tables(body: QueryBody) -> List[Dict[str, Any]]:
    """The page's tables, checked against the files on disk."""
    if not body.tables:
        raise HTTPException(status_code=400, detail="Add at least one table.")
    if len(body.tables) > MAX_TABLES:
        raise HTTPException(status_code=400, detail=f"Use at most {MAX_TABLES} tables.")
    tables, seen = [], set()
    for table in body.tables:
        name = table.name.strip()
        if not TABLE_NAME.match(name):
            raise HTTPException(status_code=400,
                                detail=f"'{name}' cannot be a table name. Use letters, digits and _, "
                                       "starting with a letter.")
        if name.lower() in seen:
            raise HTTPException(status_code=400, detail=f"Two tables are named '{name}'.")
        seen.add(name.lower())
        if table.mode not in TABLE_MODES:
            raise HTTPException(status_code=400, detail=f"Unknown way to read a table: {table.mode}")
        info = _files.get(f"{table.path}|{table.sheet}") or _info(table.path, table.sheet)
        tables.append({"name": name, "path": info["path"], "data_path": info["data_path"],
                       "sheet": info["sheet"], "format": info["format"], "delimiter": info["delimiter"], "columns": info["columns"],
                       "mode": table.mode, "sorted_by": table.sorted_by})
    return tables


def _check(sql: str, tables: List[Dict[str, Any]], options: Dict[str, Any]) -> Dict[str, Any]:
    try:
        return check_query(sql, tables, options)
    except (QueryError, OSError) as exc:
        raise QueryError(str(exc)) from None


class SuggestBody(BaseModel):
    tables: List[PathBody]


@app.post("/api/suggest")
def api_suggest(body: SuggestBody):
    """For each file after the first: the columns that look like the same thing as a column of the first."""
    if len(body.tables) < 2:
        return {"matches": []}
    infos = [_info(table.path, table.sheet) for table in body.tables[:MAX_TABLES]]
    matches = []
    for info in infos[1:]:
        guess = suggest_mapping(infos[0], info)
        matches.append({"key": guess["key"], "pairs": guess["pairs"]})
    # Columns that look alike between the other files too, for up to six files.
    others = []
    if len(infos) <= 6:
        for left in range(1, len(infos)):
            for right in range(left + 1, len(infos)):
                pairs = suggest_mapping(infos[left], infos[right])["pairs"]
                if pairs:
                    others.append({"left": left, "right": right, "pairs": pairs})
    return {"matches": matches, "others": others}


@app.get("/api/query/config")
def api_query_config():
    """What this installation can do: the Rust extension, Polars, cores and the OpenAI key."""
    import importlib.util
    import os

    from ..engine import Engine
    return {"native": Engine.native_available(), "polars": importlib.util.find_spec("polars") is not None,
            "cores": os.cpu_count() or 1, "ask": ask.settings()}


@app.post("/api/query/check")
def api_query_check(body: QueryBody):
    tables = _tables(body)
    try:
        return {"ok": True, **_check(body.sql, tables, body.options.model_dump())}
    except QueryError as exc:
        return {"ok": False, "error": str(exc)}


@app.post("/api/query/ask")
def api_query_ask(body: QueryBody):
    """Write SQL for a question in plain language. Sends table and column names to OpenAI, no rows."""
    tables = _tables(body)
    if not body.question.strip():
        raise HTTPException(status_code=400, detail="Describe what you want to see.")
    options = body.options.model_dump()
    try:
        return ask.write_sql(body.question, tables, lambda sql: _check(sql, tables, options))
    except ask.AskError as exc:
        raise HTTPException(status_code=502, detail=str(exc))


@app.post("/api/query/run")
def api_query_run(body: QueryBody):
    tables = _tables(body)
    options = body.options.model_dump()
    try:
        checked = _check(body.sql, tables, options)
    except QueryError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    spec = {"kind": "sql", "sql": body.sql.strip(), "tables": tables, "options": options,
            "columns": checked["columns"], "how": checked["how"], "how_label": checked["how_label"]}
    try:
        job = jobs.start(spec)
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    return {"id": job.id}


@app.get("/")
def index():
    return FileResponse(STATIC / "index.html", headers={"Cache-Control": "no-cache"})


@app.get("/guide")
def guide():
    return FileResponse(STATIC / "guide.html", headers={"Cache-Control": "no-cache"})


app.mount("/static", StaticFiles(directory=STATIC), name="static")
