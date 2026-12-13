import csv
import json
import random
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field
from retrieval import app as retrieval_app, search as retrieve_failures

NODE_TYPES = {
    "gpu-s": (1, 1.0),
    "gpu-m": (4, 4.5),
    "gpu-l": (8, 8.5),
}
PRIORITY_ORDER = {"high": 0, "normal": 1, "low": 2}


def utcnow(db: sqlite3.Connection) -> datetime:
    row = db.execute("SELECT value FROM state WHERE key='clock'").fetchone()
    return datetime.fromisoformat(row[0])


def set_clock(db: sqlite3.Connection, now: datetime) -> None:
    db.execute(
        "INSERT INTO state(key,value) VALUES('clock',?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (now.isoformat(),),
    )
    db.commit()


class SubmitRequest(BaseModel):
    team: str = Field(min_length=1)
    gpus: int
    estimated_minutes: int = Field(gt=0)
    priority: str = "normal"
    client_key: Optional[str] = None


class CompleteRequest(BaseModel):
    outcome: str


class CancelRequest(BaseModel):
    pass


class Broker:
    def __init__(self, db_path: str = "job_broker.db", idle_minutes: int = 10, fairness_policy: str = "priority"):
        self.db_path = db_path
        self.idle_minutes = idle_minutes
        self.fairness_policy = fairness_policy
        self.db = sqlite3.connect(db_path, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self._init_db()
        self.capacity_fail_streak = 0

    def close(self) -> None:
        self.db.close()

    def _init_db(self) -> None:
        self.db.executescript(
            """
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS state (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS idempotency (client_key TEXT PRIMARY KEY, job_id TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS jobs (
              id TEXT PRIMARY KEY, team TEXT NOT NULL, gpus INTEGER NOT NULL,
              estimated_minutes INTEGER NOT NULL, priority TEXT NOT NULL, state TEXT NOT NULL,
              outcome TEXT, submitted_at TEXT NOT NULL, started_at TEXT, finished_at TEXT,
              node_id TEXT, wait_seconds INTEGER DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS nodes (
              id TEXT PRIMARY KEY, type TEXT NOT NULL, team TEXT,
              state TEXT NOT NULL, launched_at TEXT NOT NULL, ready_at TEXT,
              terminated_at TEXT, idle_since TEXT, launch_failed INTEGER DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS accounting (
              id INTEGER PRIMARY KEY AUTOINCREMENT, node_id TEXT NOT NULL,
              team TEXT, started_at TEXT NOT NULL, ended_at TEXT NOT NULL,
              seconds INTEGER NOT NULL, gpu_hours REAL NOT NULL, cost REAL NOT NULL
            );
            """
        )
        if not self.db.execute("SELECT 1 FROM state WHERE key='clock'").fetchone():
            set_clock(self.db, datetime.now(timezone.utc).replace(microsecond=0))
        self.db.commit()

    def submit(self, req: SubmitRequest) -> dict:
        if req.gpus not in (1, 2, 4, 8):
            raise HTTPException(400, "gpus must be 1, 2, 4 or 8")
        if req.priority not in PRIORITY_ORDER:
            raise HTTPException(400, "priority must be low, normal or high")
        if req.client_key:
            row = self.db.execute(
                "SELECT job_id FROM idempotency WHERE client_key=?", (req.client_key,)
            ).fetchone()
            if row:
                return self.get_job(row["job_id"])
        job_id = str(uuid.uuid4())
        now = utcnow(self.db)
        self.db.execute(
            "INSERT INTO jobs(id,team,gpus,estimated_minutes,priority,state,submitted_at) "
            "VALUES(?,?,?,?,?, 'queued',?)",
            (job_id, req.team, req.gpus, req.estimated_minutes, req.priority, now.isoformat()),
        )
        if req.client_key:
            self.db.execute(
                "INSERT INTO idempotency(client_key,job_id) VALUES(?,?)",
                (req.client_key, job_id),
            )
        self.db.commit()
        self.tick()
        return self.get_job(job_id)

    def get_job(self, job_id: str) -> dict:
        row = self.db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        if not row:
            raise HTTPException(404, "job not found")
        return dict(row)

    def cancel(self, job_id: str) -> dict:
        row = self.db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        if not row:
            raise HTTPException(404, "job not found")
        if row["state"] not in ("queued", "running"):
            raise HTTPException(409, "job is not cancellable")
        now = utcnow(self.db)
        self.db.execute(
            "UPDATE jobs SET state='cancelled',outcome='cancelled',finished_at=? WHERE id=?",
            (now.isoformat(), job_id),
        )
        self.db.commit()
        self.tick()
        return self.get_job(job_id)

    def complete(self, job_id: str, outcome: str) -> dict:
        if outcome not in ("succeeded", "failed"):
            raise HTTPException(400, "outcome must be succeeded or failed")
        row = self.db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        if not row:
            raise HTTPException(404, "job not found")
        if row["state"] != "running":
            raise HTTPException(409, "job is not running")
        now = utcnow(self.db)
        self.db.execute(
            "UPDATE jobs SET state=?,outcome=?,finished_at=? WHERE id=?",
            (outcome, outcome, now.isoformat(), job_id),
        )
        self.db.commit()
        self.tick()
        return self.get_job(job_id)

    def list_jobs(self, state: Optional[str] = None) -> list[dict]:
        if state:
            rows = self.db.execute("SELECT * FROM jobs WHERE state=? ORDER BY submitted_at", (state,))
        else:
            rows = self.db.execute("SELECT * FROM jobs ORDER BY submitted_at")
        return [dict(r) for r in rows]

    def list_nodes(self) -> list[dict]:
        rows = self.db.execute("SELECT * FROM nodes ORDER BY launched_at")
        result = []
        now = utcnow(self.db)
        for r in rows:
            d = dict(r)
            if d["state"] == "ready":
                used = sum(
                    j["gpus"] for j in self.list_jobs()
                    if j["node_id"] == d["id"] and j["state"] == "running"
                )
                d["free_gpus"] = NODE_TYPES[d["type"]][0] - used
            result.append(d)
        return result

    def advance(self, minutes: int) -> None:
        now = utcnow(self.db)
        set_clock(self.db, now.replace(second=0) + __import__("datetime").timedelta(minutes=minutes))
        self.tick()

    def tick(self) -> None:
        now = utcnow(self.db)
        # Starting nodes become ready after their launch window.
        self.db.execute(
            "UPDATE nodes SET state='ready',idle_since=? "
            "WHERE state='starting' AND ready_at<=?",
            (now.isoformat(), now.isoformat()),
        )
        # Mark deliberately failed launches (3% on a launch).
        self.db.commit()
        self._reap_idle()
        self._schedule()
        self.db.commit()

    def _node_for(self, gpus: int) -> Optional[str]:
        for name, (capacity, _) in NODE_TYPES.items():
            if capacity >= gpus:
                return name
        return None

    def _schedule(self) -> None:
        now = utcnow(self.db)
        if self.fairness_policy == "fifo":
            jobs = self.db.execute(
                "SELECT * FROM jobs WHERE state='queued' ORDER BY submitted_at"
            ).fetchall()
        else:
            jobs = self.db.execute(
                "SELECT * FROM jobs WHERE state='queued' ORDER BY "
                "CASE priority WHEN 'high' THEN 0 WHEN 'normal' THEN 1 ELSE 2 END,"
                "submitted_at"
            ).fetchall()
        # Implement team round-robin only among jobs with the same priority by rotating team order.
        grouped = {}
        for j in jobs:
            grouped.setdefault(j["priority"], [])
            grouped[j["priority"]].append(j)
        priority_order = ("high", "normal", "low") if self.fairness_policy == "priority" else None
        if priority_order:
            ordered_groups = [(priority, grouped.get(priority, [])) for priority in priority_order]
        else:
            ordered_groups = [("fifo", jobs)]
        for _, priority_jobs in ordered_groups:
            for job in priority_jobs:
                team = job["team"]
                node = self.db.execute(
                    "SELECT * FROM nodes WHERE state='ready' AND team=? "
                    "ORDER BY launched_at",
                    (team,),
                ).fetchall()
                target = None
                for n in node:
                    used = sum(
                        r["gpus"] for r in self.db.execute(
                            "SELECT gpus FROM jobs WHERE node_id=? AND state='running'", (n["id"],)
                        )
                    )
                    if NODE_TYPES[n["type"]][0] - used >= job["gpus"]:
                        target = n["id"]
                        break
                if not target:
                    live_count = self.db.execute(
                        "SELECT COUNT(*) FROM nodes WHERE state IN ('starting','ready')"
                    ).fetchone()[0]
                    if live_count >= 10:
                        continue
                    node_type = self._node_for(job["gpus"])
                    if not node_type:
                        continue
                    node_id = "n-" + str(uuid.uuid4())[:8]
                    ready_at = now + __import__("datetime").timedelta(minutes=random.randint(4, 8))
                    # Synthetic burst of capacity failures: 20% start burst, then 2 successes.
                    if self.capacity_fail_streak or random.random() < 0.15:
                        self.capacity_fail_streak = 2 if not self.capacity_fail_streak else self.capacity_fail_streak - 1
                        continue
                    self.db.execute(
                        "INSERT INTO nodes(id,type,team,state,launched_at,ready_at,idle_since) "
                        "VALUES(?,?,?, 'starting',?,?,?)",
                        (node_id, node_type, team, now.isoformat(), ready_at.isoformat(), now.isoformat()),
                    )
                    self.db.commit()
                    continue
                submitted = datetime.fromisoformat(job["submitted_at"])
                wait = max(0, int((now - submitted).total_seconds()))
                self.db.execute(
                    "UPDATE jobs SET state='running',started_at=?,node_id=?,wait_seconds=? WHERE id=?",
                    (now.isoformat(), target, wait, job["id"]),
                )

    def _reap_idle(self) -> None:
        now = utcnow(self.db)
        cutoff = now - __import__("datetime").timedelta(minutes=self.idle_minutes)
        rows = self.db.execute("SELECT * FROM nodes WHERE state='ready'").fetchall()
        for node in rows:
            running = self.db.execute(
                "SELECT COUNT(*) FROM jobs WHERE node_id=? AND state='running'", (node["id"],)
            ).fetchone()[0]
            if running:
                if node["idle_since"]:
                    self.db.execute("UPDATE nodes SET idle_since=NULL WHERE id=?", (node["id"],))
            else:
                if not node["idle_since"]:
                    self.db.execute("UPDATE nodes SET idle_since=? WHERE id=?", (now.isoformat(), node["id"]))
                else:
                    idle_since = datetime.fromisoformat(node["idle_since"])
                    if idle_since <= cutoff:
                        self._terminate(node)

    def _terminate(self, node: sqlite3.Row) -> None:
        now = utcnow(self.db)
        launched = datetime.fromisoformat(node["launched_at"])
        seconds = max(600, int((now - launched).total_seconds()))
        if seconds > 600:
            seconds = ((seconds + 59) // 60) * 60
        hourly = NODE_TYPES[node["type"]][1]
        gpu_hours = NODE_TYPES[node["type"]][0] * seconds / 3600
        cost = hourly * seconds / 3600
        self.db.execute(
            "INSERT INTO accounting(node_id,team,started_at,ended_at,seconds,gpu_hours,cost) "
            "VALUES(?,?,?,?,?,?,?)",
            (node["id"], node["team"], node["launched_at"], now.isoformat(),
             seconds, gpu_hours, cost),
        )
        self.db.execute(
            "UPDATE nodes SET state='terminated',terminated_at=? WHERE id=?",
            (now.isoformat(), node["id"]),
        )

    def cost_report(self, start: str, end: str) -> dict:
        rows = self.db.execute(
            "SELECT * FROM accounting WHERE ended_at>=? AND started_at<=?",
            (start, end),
        ).fetchall()
        teams = {}
        total = 0.0
        total_gpu_hours = 0.0
        for r in rows:
            team = r["team"] or "unattributed"
            teams.setdefault(team, {"cost": 0.0, "gpu_hours": 0.0, "idle_gpu_hours": 0.0, "node_gpu_hours": 0.0})
            teams[team]["cost"] += r["cost"]
            teams[team]["node_gpu_hours"] += r["gpu_hours"]
            total += r["cost"]
            total_gpu_hours += r["gpu_hours"]
        now = utcnow(self.db)
        live_nodes = self.db.execute(
            "SELECT * FROM nodes WHERE state IN ('starting','ready')"
        ).fetchall()
        for node in live_nodes:
            launched = datetime.fromisoformat(node["launched_at"])
            seconds = max(600, int((now - launched).total_seconds()))
            team = node["team"] or "unattributed"
            hourly = NODE_TYPES[node["type"]][1]
            cost = hourly * seconds / 3600
            gpu_hours = NODE_TYPES[node["type"]][0] * seconds / 3600
            teams.setdefault(team, {"cost": 0.0, "gpu_hours": 0.0, "idle_gpu_hours": 0.0, "node_gpu_hours": 0.0})
            teams[team]["cost"] += cost
            teams[team]["node_gpu_hours"] += gpu_hours
            total += cost
            total_gpu_hours += gpu_hours
        # Count running job GPU-hours in the window.
        job_rows = self.db.execute(
            "SELECT team,gpus,started_at,finished_at FROM jobs "
            "WHERE state IN ('succeeded','failed','cancelled') "
            "AND submitted_at>=? AND submitted_at<=?",
            (start, end),
        ).fetchall()
        per_team_job = {}
        for j in job_rows:
            started = datetime.fromisoformat(j["started_at"]) if j["started_at"] else None
            finished = datetime.fromisoformat(j["finished_at"]) if j["finished_at"] else None
            if started and finished:
                hours = j["gpus"] * max(0, (finished - started).total_seconds()) / 3600
                per_team_job[j["team"]] = per_team_job.get(j["team"], 0.0) + hours
        for team, gpu_hours in per_team_job.items():
            teams.setdefault(team, {"cost": 0.0, "gpu_hours": 0.0, "idle_gpu_hours": 0.0, "node_gpu_hours": 0.0})
            teams[team]["gpu_hours"] = gpu_hours
        for team, v in teams.items():
            idle = max(0.0, v["gpu_hours"] - per_team_job.get(team, 0.0))
            v["idle_gpu_hours"] = max(0.0, v["node_gpu_hours"] - v["gpu_hours"])
        return {"start": start, "end": end, "total_cost": round(total, 6),
                "total_gpu_hours": round(total_gpu_hours, 6),
                "by_team": teams}


base_dir = Path(__file__).resolve().parent
broker = Broker(str(base_dir / "job_broker.db"))
app = FastAPI(title="Northwind Shared GPU Job Broker", version="1.0")


@app.post("/jobs", status_code=201)
def submit(req: SubmitRequest):
    return broker.submit(req)


@app.get("/jobs/{job_id}")
def get_job(job_id: str):
    return broker.get_job(job_id)


@app.post("/jobs/{job_id}/cancel")
def cancel_job(job_id: str):
    return broker.cancel(job_id)


@app.post("/jobs/{job_id}/complete")
def complete_job(job_id: str, req: CompleteRequest):
    return broker.complete(job_id, req.outcome)


@app.get("/jobs")
def list_jobs(state: Optional[str] = None):
    return {"jobs": broker.list_jobs(state)}


@app.get("/nodes")
def list_nodes():
    return {"nodes": broker.list_nodes()}


@app.post("/clock/advance")
def advance(minutes: int = Query(gt=0)):
    broker.advance(minutes)
    return {"clock": utcnow(broker.db).isoformat()}


@app.get("/cost")
def cost(start: str, end: str):
    return broker.cost_report(start, end)


@app.post("/retrieve")
def retrieve(query: str, k: int = 5):
    return {"query": query, "results": retrieve_failures(query, k)}


app.mount("/retrieval", retrieval_app)
