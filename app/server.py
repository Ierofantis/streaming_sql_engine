"""
Local HTTP server for the File Compare app.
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

from .demo import generate_demo
from .jobs import JobManager
from .sources import inspect_file, suggest_mapping
from .worker import LETTERS, build_query, plan_chain

STATIC = Path(__file__).parent / "static"
MODES = {"matches", "only", "only_a", "only_b", "differ"}
MAX_FILES = 12
STRATEGIES = {"index", "index_rust", "memory", "merge", "merge_rust", "merge_rust_1", "duckdb"}
LOCAL_HOSTS = {"127.0.0.1", "localhost", "[::1]"}

jobs = JobManager()


@asynccontextmanager
async def _lifespan(_app):
    yield
    jobs.shutdown()  # stop a comparison that is still running


# A local tool sends no telemetry, whatever OpenTelemetry settings the shell carries.
app = FastAPI(
    title="File Compare",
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
    return await call_next(request)


class PathBody(BaseModel):
    path: str


class SuggestBody(BaseModel):
    a: str
    b: str


class DemoBody(BaseModel):
    rows: int = 200_000
    sorted: bool = False


class SideBody(BaseModel):
    path: str
    key: str


class PairBody(BaseModel):
    a: str            # column of file A
    b: str            # column of the other file
    file: int = 1     # which other file: 1 is B, 2 is C, ...


class JobBody(BaseModel):
    files: List[SideBody] = []      # two or more files; the first is file A
    a: Optional[SideBody] = None    # the two-file form, kept for older callers
    b: Optional[SideBody] = None
    mode: str                       # matches, only (with target), differ
    target: int = 0                 # for "only": the file whose unmatched rows are shown
    strategy: str = "index"
    pairs: List[PairBody] = []


def _info(path: str) -> Dict[str, Any]:
    try:
        info = inspect_file(path)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except OSError as exc:
        raise HTTPException(status_code=400, detail=f"Could not read {path}: {exc.strerror or exc}")
    _files[info["path"]] = info
    return info


def _public(info: Dict[str, Any]) -> Dict[str, Any]:
    return {k: v for k, v in info.items() if not k.startswith("_")}


@app.post("/api/inspect")
def api_inspect(body: PathBody):
    return _public(_info(body.path))


@app.post("/api/suggest")
def api_suggest(body: SuggestBody):
    return suggest_mapping(_files.get(body.a) or _info(body.a), _files.get(body.b) or _info(body.b))


@app.post("/api/pick")
def api_pick():
    """Open the operating system's file dialog on this machine and return the chosen path."""
    script = (
        "import tkinter, tkinter.filedialog as fd\n"
        "root = tkinter.Tk(); root.withdraw(); root.attributes('-topmost', True)\n"
        "print(fd.askopenfilename(title='Choose a file to compare', filetypes=["
        "('Data files', '*.csv *.tsv *.txt *.jsonl *.ndjson *.xlsx *.xlsm'), ('All files', '*.*')]))\n"
    )
    try:
        result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=600)
    except subprocess.TimeoutExpired:
        return {"path": ""}
    if result.returncode != 0:
        raise HTTPException(status_code=501, detail="The file dialog is not available here. Paste the file path instead.")
    return {"path": result.stdout.strip()}


@app.post("/api/demo")
def api_demo(body: DemoBody):
    if not 1_000 <= body.rows <= 20_000_000:
        raise HTTPException(status_code=400, detail="Choose between 1,000 and 20,000,000 rows.")
    return generate_demo(body.rows, body.sorted)


def _spec(body: JobBody) -> Dict[str, Any]:
    """Validate a comparison request against the inspected files."""
    if body.mode not in MODES:
        raise HTTPException(status_code=400, detail=f"Unknown comparison: {body.mode}")
    if body.strategy not in STRATEGIES:
        raise HTTPException(status_code=400, detail=f"Unknown join strategy: {body.strategy}")
    sides = body.files or [side for side in (body.a, body.b) if side]
    if len(sides) < 2:
        raise HTTPException(status_code=400, detail="Choose at least two files to compare.")
    if len(sides) > MAX_FILES:
        raise HTTPException(status_code=400, detail=f"Compare at most {MAX_FILES} files at a time.")

    mode, target = body.mode, body.target
    if mode in ("only_a", "only_b"):
        mode, target = "only", 0 if mode == "only_a" else 1
    if mode == "only" and not 0 <= target < len(sides):
        raise HTTPException(status_code=400, detail="Choose which file's unmatched rows to show.")

    files = []
    for position, value in enumerate(sides):
        info = _files.get(value.path) or _info(value.path)
        if value.key not in info["columns"]:
            raise HTTPException(status_code=400,
                                detail=f"File {LETTERS[position]} has no column named '{value.key}'.")
        files.append({"path": info["path"], "data_path": info["data_path"],
                      "key": value.key, "columns": info["columns"]})

    pairs = []
    if mode == "differ":
        if not body.pairs:
            raise HTTPException(status_code=400, detail="Add at least one pair of columns to compare.")
        for pair in body.pairs:
            if not 1 <= pair.file < len(files):
                raise HTTPException(status_code=400, detail="A column pair names a file that is not in the comparison.")
            if pair.a not in files[0]["columns"] or pair.b not in files[pair.file]["columns"]:
                raise HTTPException(status_code=400, detail=f"Unknown column in pair {pair.a} / {pair.b}.")
            pairs.append({"a": pair.a, "file": pair.file, "b": pair.b})

    if mode == "matches":
        label = "Rows in both files" if len(files) == 2 else f"Rows in all {len(files)} files"
    elif mode == "only":
        label = f"Rows only in {LETTERS[target]}"
    else:
        label = "Values that differ"

    if len(files) == 2:
        return {
            "mode": {0: "only_a", 1: "only_b"}[target] if mode == "only" else mode,
            "mode_label": label, "strategy": body.strategy,
            "a": files[0], "b": files[1],
            "pairs": [{"a": p["a"], "b": p["b"]} for p in pairs],
        }
    if body.strategy == "duckdb":
        raise HTTPException(status_code=400,
                            detail="The DuckDB comparison is set up for two files. Choose another join strategy.")
    return {"mode": mode, "mode_label": label, "target": target, "strategy": body.strategy,
            "files": files, "pairs": pairs}


@app.post("/api/sql")
def api_sql(body: JobBody):
    """The SQL a run with these settings will execute."""
    spec = _spec(body)
    if "files" in spec:
        plan = plan_chain(spec)
        return {"sql": plan["sql"], "columns": plan["columns"]}
    return build_query(spec)


@app.post("/api/jobs")
def api_start(body: JobBody):
    spec = _spec(body)
    try:
        job = jobs.start(spec)
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    return {"id": job.id}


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
    return FileResponse(output, media_type="text/csv", filename=f"compare-{job.spec['mode']}-{job.id}.csv")


@app.get("/api/runs")
def api_runs():
    running = jobs.running()
    return {"runs": jobs.history, "running": running.id if running else None}


@app.get("/")
def index():
    return FileResponse(STATIC / "index.html", headers={"Cache-Control": "no-cache"})


app.mount("/static", StaticFiles(directory=STATIC), name="static")
