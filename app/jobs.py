"""
Job manager: starts comparison workers, collects their events, keeps run history.
"""

import json
import os
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional

from .sources import app_dir

# The worker starts with polars masked: the comparison joins do not use it,
# and importing it would add its footprint to every memory reading.
_BOOT = (
    "import sys; sys.modules['polars'] = None; "
    "from streaming_sql_engine.app.worker import main; sys.exit(main(sys.argv[1]))"
)
_PACKAGE_PARENT = str(Path(__file__).resolve().parents[2])
_KEEP_ROWS_FOR = 60
MAX_HISTORY = 30


class Job:
    def __init__(self, job_id: str, spec: Dict[str, Any]):
        self.id = job_id
        self.spec = spec
        self.state = "running"
        self.events: List[Dict[str, Any]] = []
        self.process: Optional[subprocess.Popen] = None
        self.started_at = time.time()
        self.summary: Optional[Dict[str, Any]] = None
        self.lock = threading.Lock()

    def add(self, event: Dict[str, Any]) -> None:
        with self.lock:
            self.events.append(event)
            # Old ticks keep their numbers but drop their row payloads.
            if len(self.events) > _KEEP_ROWS_FOR:
                self.events[-_KEEP_ROWS_FOR - 1].pop("rows", None)


class JobManager:
    def __init__(self):
        self.jobs: Dict[str, Job] = {}
        self.history: List[Dict[str, Any]] = []
        self.lock = threading.Lock()

    def running(self) -> Optional[Job]:
        for job in self.jobs.values():
            if job.state == "running":
                return job
        return None

    def start(self, spec: Dict[str, Any]) -> Job:
        with self.lock:
            if self.running():
                raise RuntimeError("A run is already in progress. Stop it before starting another.")
            job_id = uuid.uuid4().hex[:12]
            run_dir = app_dir("runs")
            spec = dict(spec, output=str(run_dir / f"{job_id}.csv"))
            spec_path = run_dir / f"{job_id}.json"
            spec_path.write_text(json.dumps(spec), encoding="utf-8")
            job = Job(job_id, spec)

            env = dict(os.environ)
            env["PYTHONPATH"] = _PACKAGE_PARENT + os.pathsep + env.get("PYTHONPATH", "")
            env["PYTHONIOENCODING"] = "utf-8"
            stderr_file = open(run_dir / f"{job_id}.log", "w", encoding="utf-8")
            flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
            job.process = subprocess.Popen(
                [sys.executable, "-c", _BOOT, str(spec_path)],
                stdout=subprocess.PIPE,
                stderr=stderr_file,
                env=env,
                creationflags=flags,
            )
            self.jobs[job_id] = job
            threading.Thread(target=self._read, args=(job, stderr_file), daemon=True).start()
            return job

    def _read(self, job: Job, stderr_file) -> None:
        start_event: Dict[str, Any] = {}
        last_tick: Dict[str, Any] = {}
        try:
            for raw in job.process.stdout:
                try:
                    event = json.loads(raw.decode("utf-8", errors="replace"))
                except ValueError:
                    continue
                kind = event.get("type")
                if kind == "start":
                    start_event = event
                elif kind == "tick":
                    last_tick = event
                elif kind == "done":
                    job.state = "done"
                    job.summary = self._summarize(job, start_event, event, "done")
                    event["run"] = job.summary
                elif kind == "error":
                    job.state = "error"
                job.add(event)
        finally:
            code = job.process.wait()
            stderr_file.close()
            if job.state == "running":
                # The worker ended without a done or error message.
                job.state = "error"
                detail = self._log_tail(job)
                job.add({"type": "error",
                         "message": f"The comparison process stopped unexpectedly (exit code {code}). {detail}".strip()})
            if job.state == "cancelled":
                job.summary = self._summarize(job, start_event, last_tick, "cancelled")
                job.add({"type": "cancelled", "run": job.summary})
            if job.summary:
                with self.lock:
                    self.history.insert(0, job.summary)
                    del self.history[MAX_HISTORY:]

    def _log_tail(self, job: Job) -> str:
        try:
            lines = (app_dir("runs") / f"{job.id}.log").read_text(encoding="utf-8").strip().splitlines()
            return lines[-1] if lines else ""
        except OSError:
            return ""

    def _summarize(self, job: Job, start: Dict[str, Any], last: Dict[str, Any], state: str) -> Dict[str, Any]:
        elapsed = last.get("elapsed", 0) or 0
        probe_rows = last.get("probe_rows", 0)
        if job.spec.get("kind") == "sql":
            out = last.get("out", 0)
            return {
                "id": job.id,
                "kind": "sql",
                "state": state,
                "started_at": job.started_at,
                "mode": "sql",
                "mode_label": "SQL query",
                "sql": job.spec["sql"],
                "strategy": job.spec.get("how"),
                "strategy_label": last.get("how_label") or job.spec.get("how_label") or "SQL engine",
                "options": job.spec.get("options", {}),
                "how": last.get("how"),
                "files": [table["name"] for table in job.spec["tables"]],
                "elapsed": elapsed,
                "probe_rows": 0,
                "build_rows": 0,
                "joined": out,
                "out": out,
                "peak": last.get("peak", 0),
                "baseline": start.get("baseline", 0),
                "rows_per_sec": round(out / elapsed) if elapsed else 0,
            }
        return {
            "id": job.id,
            "state": state,
            "started_at": job.started_at,
            "mode": job.spec["mode"],
            "strategy": job.spec["strategy"],
            "strategy_label": start.get("strategy_label", job.spec["strategy"]),
            "mode_label": job.spec.get("mode_label", ""),
            "files": [Path(f["path"]).name for f in (job.spec.get("files") or [job.spec["a"], job.spec["b"]])],
            "elapsed": elapsed,
            "probe_rows": probe_rows,
            "build_rows": last.get("build_rows", 0),
            "joined": last.get("joined", 0),
            "out": last.get("out", 0),
            "peak": last.get("peak", 0),
            "baseline": start.get("baseline", 0),
            "rows_per_sec": round((probe_rows + last.get("build_rows", 0)) / elapsed) if elapsed else 0,
        }

    def cancel(self, job_id: str) -> bool:
        job = self.jobs.get(job_id)
        if not job or job.state != "running":
            return False
        job.state = "cancelled"
        job.process.terminate()
        return True

    def shutdown(self) -> None:
        for job in self.jobs.values():
            if job.state == "running":
                job.state = "cancelled"
                job.process.terminate()
