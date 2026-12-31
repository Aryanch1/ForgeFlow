"""ForgeFlow durable task and workflow engine.

One SQLite file is the whole durability layer. Every run, attempt,
checkpoint, event and schedule survives a process restart, so a worker
can crash mid flight and the next worker picks the work back up from
its lease expiry instead of losing it.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

from .cron import CronExpression

STATUSES = (
    "queued",
    "blocked",
    "running",
    "sleeping",
    "waiting",
    "succeeded",
    "failed",
    "dead",
    "cancelled",
    "skipped",
)
TERMINAL = {"succeeded", "failed", "dead", "cancelled", "skipped"}


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).isoformat()


def _parse(moment: str | None) -> datetime | None:
    if not moment:
        return None
    parsed = datetime.fromisoformat(moment)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _jsonable(value: Any) -> Any:
    json.dumps(value)
    return value


class DurableSleep(Exception):
    """Pause this run and resume it after the given seconds."""

    def __init__(self, seconds: float):
        super().__init__(f"durable sleep for {seconds} seconds")
        self.seconds = max(0.0, float(seconds))


class WaitForEvent(Exception):
    """Pause this run until an event with this name is emitted."""

    def __init__(self, event_name: str):
        super().__init__(f"waiting for event {event_name}")
        self.event_name = event_name


@dataclass
class TaskDef:
    name: str
    func: Callable[..., Any]
    retries: int = 3
    backoff_seconds: float = 2.0
    priority: int = 0
    concurrency_limit: int | None = None
    rate_limit: tuple[int, float] | None = None


@dataclass
class TaskContext:
    """What a running task can use: state, checkpoints and pauses."""

    engine: "ForgeFlow"
    run_id: str
    attempt: int
    state: dict[str, Any] = field(default_factory=dict)
    event_payload: Any = None

    def checkpoint(self, key: str, value: Any) -> Any:
        """Persist a value so a retry resumes with it already known."""
        self.state[key] = _jsonable(value)
        self.engine._save_state(self.run_id, self.state)
        return value

    def step(self, name: str, func: Callable[[], Any]) -> Any:
        """Run ``func`` once ever for this run and memoize its result.

        On a retry the stored result comes back without running the
        function again, which is how a long agent task avoids paying
        twice for work it already finished before a crash.
        """
        key = f"step:{name}"
        if key in self.state:
            return self.state[key]
        result = _jsonable(func())
        self.checkpoint(key, result)
        return result

    def sleep(self, seconds: float) -> None:
        raise DurableSleep(seconds)

    def wait_for_event(self, event_name: str) -> None:
        raise WaitForEvent(event_name)

    def log(self, message: str) -> None:
        self.engine._record(self.run_id, "log", {"message": str(message)})


class ForgeFlow:
    """Durable background tasks, DAG workflows and schedules."""

    def __init__(self, db_path: str | Path = "forgeflow.db"):
        self.db_path = str(db_path)
        self.tasks: dict[str, TaskDef] = {}
        self._lock = threading.Lock()
        self._init_db()

    # ------------------------------------------------------------------
    # storage
    # ------------------------------------------------------------------
    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        return conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS workflows (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    status TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS runs (
                    id TEXT PRIMARY KEY,
                    kind TEXT NOT NULL DEFAULT 'task',
                    task_name TEXT NOT NULL,
                    status TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    output TEXT,
                    error TEXT,
                    priority INTEGER NOT NULL DEFAULT 0,
                    attempt INTEGER NOT NULL DEFAULT 0,
                    max_retries INTEGER NOT NULL DEFAULT 3,
                    backoff_seconds REAL NOT NULL DEFAULT 2.0,
                    run_at TEXT NOT NULL,
                    idempotency_key TEXT UNIQUE,
                    concurrency_key TEXT,
                    workflow_id TEXT,
                    step_id TEXT,
                    depends_on TEXT NOT NULL DEFAULT '[]',
                    state TEXT NOT NULL DEFAULT '{}',
                    waiting_for TEXT,
                    event_payload TEXT,
                    worker_id TEXT,
                    lease_expires_at TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    started_at TEXT,
                    finished_at TEXT
                );
                CREATE TABLE IF NOT EXISTS history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id TEXT NOT NULL,
                    event TEXT NOT NULL,
                    detail TEXT NOT NULL DEFAULT '{}',
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS schedules (
                    id TEXT PRIMARY KEY,
                    name TEXT UNIQUE NOT NULL,
                    task_name TEXT NOT NULL,
                    cron TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    next_run_at TEXT NOT NULL,
                    last_run_at TEXT,
                    enabled INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL
                );
                """
            )

    def _record(self, run_id: str, event: str, detail: dict | None = None) -> None:
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO history (run_id, event, detail, created_at) VALUES (?, ?, ?, ?)",
                (run_id, event, json.dumps(detail or {}), _iso(_now())),
            )

    def _save_state(self, run_id: str, state: dict) -> None:
        with self._connect() as conn:
            conn.execute(
                "UPDATE runs SET state = ?, updated_at = ? WHERE id = ?",
                (json.dumps(state), _iso(_now()), run_id),
            )

    # ------------------------------------------------------------------
    # registration
    # ------------------------------------------------------------------
    def task(
        self,
        name: str | None = None,
        *,
        retries: int = 3,
        backoff_seconds: float = 2.0,
        priority: int = 0,
        concurrency_limit: int | None = None,
        rate_limit: tuple[int, float] | None = None,
    ) -> Callable:
        def decorator(func: Callable) -> Callable:
            task_name = name or func.__name__
            self.tasks[task_name] = TaskDef(
                name=task_name,
                func=func,
                retries=max(0, retries),
                backoff_seconds=max(0.0, backoff_seconds),
                priority=priority,
                concurrency_limit=concurrency_limit,
                rate_limit=rate_limit,
            )
            return func

        return decorator

    def register(self, definition: TaskDef) -> None:
        self.tasks[definition.name] = definition

    # ------------------------------------------------------------------
    # enqueue
    # ------------------------------------------------------------------
    def enqueue(
        self,
        task_name: str,
        payload: Any = None,
        *,
        priority: int | None = None,
        delay_seconds: float = 0,
        run_at: datetime | None = None,
        idempotency_key: str | None = None,
        concurrency_key: str | None = None,
        max_retries: int | None = None,
    ) -> str:
        definition = self.tasks.get(task_name)
        when = run_at or (_now() + timedelta(seconds=max(0.0, delay_seconds)))
        return self._insert_run(
            task_name=task_name,
            payload=payload if payload is not None else {},
            priority=priority if priority is not None else (definition.priority if definition else 0),
            max_retries=max_retries if max_retries is not None else (definition.retries if definition else 3),
            backoff_seconds=definition.backoff_seconds if definition else 2.0,
            run_at=when,
            idempotency_key=idempotency_key,
            concurrency_key=concurrency_key,
            status="queued",
        )

    def _insert_run(self, **fields: Any) -> str:
        run_id = uuid.uuid4().hex[:16]
        now = _iso(_now())
        with self._connect() as conn:
            if fields.get("idempotency_key"):
                existing = conn.execute(
                    "SELECT id FROM runs WHERE idempotency_key = ?",
                    (fields["idempotency_key"],),
                ).fetchone()
                if existing:
                    return existing["id"]
            conn.execute(
                """
                INSERT INTO runs (id, task_name, status, payload, priority,
                    max_retries, backoff_seconds, run_at, idempotency_key,
                    concurrency_key, workflow_id, step_id, depends_on,
                    created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    fields["task_name"],
                    fields.get("status", "queued"),
                    json.dumps(_jsonable(fields.get("payload", {}))),
                    fields.get("priority", 0),
                    fields.get("max_retries", 3),
                    fields.get("backoff_seconds", 2.0),
                    _iso(fields.get("run_at") or _now()),
                    fields.get("idempotency_key"),
                    fields.get("concurrency_key"),
                    fields.get("workflow_id"),
                    fields.get("step_id"),
                    json.dumps(fields.get("depends_on", [])),
                    now,
                    now,
                ),
            )
        self._record(run_id, "enqueued", {"task": fields["task_name"]})
        return run_id

    # ------------------------------------------------------------------
    # workflows
    # ------------------------------------------------------------------
    @staticmethod
    def validate_steps(steps: list[dict]) -> list[str]:
        """Return the step ids in a safe execution order, or raise."""
        if not steps:
            raise ValueError("workflow needs at least one step")
        ids = [step.get("id") for step in steps]
        if any(not step_id for step_id in ids):
            raise ValueError("every step needs an id")
        if len(set(ids)) != len(ids):
            raise ValueError("step ids must be unique")
        known = set(ids)
        for step in steps:
            if not step.get("task"):
                raise ValueError(f"step {step['id']} needs a task")
            for dependency in step.get("depends_on", []):
                if dependency not in known:
                    raise ValueError(f"step {step['id']} depends on unknown step {dependency}")
                if dependency == step["id"]:
                    raise ValueError(f"step {step['id']} depends on itself")
        order: list[str] = []
        remaining = {step["id"]: set(step.get("depends_on", [])) for step in steps}
        while remaining:
            ready = sorted(step_id for step_id, deps in remaining.items() if not deps)
            if not ready:
                raise ValueError("workflow steps contain a cycle")
            for step_id in ready:
                order.append(step_id)
                del remaining[step_id]
            for deps in remaining.values():
                deps.difference_update(ready)
        return order

    def enqueue_workflow(self, name: str, steps: list[dict], payload: Any = None) -> str:
        self.validate_steps(steps)
        workflow_id = uuid.uuid4().hex[:16]
        now = _iso(_now())
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO workflows (id, name, status, payload, created_at, updated_at) VALUES (?, ?, 'running', ?, ?, ?)",
                (workflow_id, name, json.dumps(_jsonable(payload or {})), now, now),
            )
        for step in steps:
            definition = self.tasks.get(step["task"])
            dependencies = list(step.get("depends_on", []))
            self._insert_run(
                task_name=step["task"],
                payload=step.get("payload", {}),
                priority=step.get("priority", definition.priority if definition else 0),
                max_retries=step.get("retries", definition.retries if definition else 3),
                backoff_seconds=definition.backoff_seconds if definition else 2.0,
                run_at=_now(),
                concurrency_key=step.get("concurrency_key"),
                workflow_id=workflow_id,
                step_id=step["id"],
                depends_on=dependencies,
                status="queued" if not dependencies else "blocked",
            )
        return workflow_id

    def get_workflow(self, workflow_id: str) -> dict | None:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM workflows WHERE id = ?", (workflow_id,)).fetchone()
            if not row:
                return None
            steps = conn.execute(
                "SELECT * FROM runs WHERE workflow_id = ? ORDER BY created_at, step_id",
                (workflow_id,),
            ).fetchall()
        result = dict(row)
        result["payload"] = json.loads(result["payload"])
        result["steps"] = [self._run_dict(step) for step in steps]
        return result

    def _refresh_workflow(self, workflow_id: str | None) -> None:
        if not workflow_id:
            return
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT status FROM runs WHERE workflow_id = ?", (workflow_id,)
            ).fetchall()
            statuses = [row["status"] for row in rows]
            if all(status == "succeeded" for status in statuses):
                status = "succeeded"
            elif all(status in TERMINAL for status in statuses):
                status = "failed"
            else:
                status = "running"
            conn.execute(
                "UPDATE workflows SET status = ?, updated_at = ? WHERE id = ?",
                (status, _iso(_now()), workflow_id),
            )

    def _after_step_finished(self, run: dict) -> None:
        workflow_id = run.get("workflow_id")
        if not workflow_id:
            return
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM runs WHERE workflow_id = ?", (workflow_id,)
            ).fetchall()
        by_step = {row["step_id"]: dict(row) for row in rows}
        changed = True
        while changed:
            changed = False
            for row in rows:
                current = by_step[row["step_id"]]
                if current["status"] != "blocked":
                    continue
                dependencies = json.loads(current["depends_on"])
                dep_statuses = [by_step[dep]["status"] for dep in dependencies]
                if all(status == "succeeded" for status in dep_statuses):
                    self._set_status(current["id"], "queued")
                    current["status"] = "queued"
                    changed = True
                elif any(status in {"failed", "dead", "cancelled", "skipped"} for status in dep_statuses):
                    self._set_status(current["id"], "skipped", error="a dependency did not succeed")
                    self._record(current["id"], "skipped", {"reason": "dependency failed"})
                    current["status"] = "skipped"
                    changed = True
        self._refresh_workflow(workflow_id)

    # ------------------------------------------------------------------
    # reading state
    # ------------------------------------------------------------------
    @staticmethod
    def _run_dict(row: sqlite3.Row) -> dict:
        result = dict(row)
        for key in ("payload", "output", "depends_on", "state", "event_payload"):
            if result.get(key) is not None:
                try:
                    result[key] = json.loads(result[key])
                except (TypeError, json.JSONDecodeError):
                    pass
        return result

    def get_run(self, run_id: str) -> dict | None:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM runs WHERE id = ?", (run_id,)).fetchone()
        return self._run_dict(row) if row else None

    def list_runs(self, status: str | None = None, limit: int = 50) -> list[dict]:
        query = "SELECT * FROM runs"
        params: list[Any] = []
        if status:
            query += " WHERE status = ?"
            params.append(status)
        query += " ORDER BY created_at DESC LIMIT ?"
        params.append(max(1, limit))
        with self._connect() as conn:
            rows = conn.execute(query, params).fetchall()
        return [self._run_dict(row) for row in rows]

    def history(self, run_id: str) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM history WHERE run_id = ? ORDER BY id", (run_id,)
            ).fetchall()
        result = []
        for row in rows:
            entry = dict(row)
            entry["detail"] = json.loads(entry["detail"])
            result.append(entry)
        return result

    def stats(self) -> dict:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT status, COUNT(*) AS total FROM runs GROUP BY status"
            ).fetchall()
            workflows = conn.execute(
                "SELECT status, COUNT(*) AS total FROM workflows GROUP BY status"
            ).fetchall()
            schedules = conn.execute("SELECT COUNT(*) AS total FROM schedules WHERE enabled = 1").fetchone()
        by_status = {status: 0 for status in STATUSES}
        by_status.update({row["status"]: row["total"] for row in rows})
        return {
            "runs": by_status,
            "total_runs": sum(by_status.values()),
            "workflows": {row["status"]: row["total"] for row in workflows},
            "active_schedules": schedules["total"],
            "registered_tasks": sorted(self.tasks),
        }

    def _set_status(self, run_id: str, status: str, **fields: Any) -> None:
        assignments = ["status = ?", "updated_at = ?"]
        params: list[Any] = [status, _iso(_now())]
        for key, value in fields.items():
            assignments.append(f"{key} = ?")
            params.append(value)
        params.append(run_id)
        with self._connect() as conn:
            conn.execute(f"UPDATE runs SET {', '.join(assignments)} WHERE id = ?", params)

    # ------------------------------------------------------------------
    # operator actions
    # ------------------------------------------------------------------
    def cancel(self, run_id: str) -> bool:
        run = self.get_run(run_id)
        if not run or run["status"] in TERMINAL or run["status"] == "running":
            return False
        self._set_status(run_id, "cancelled", finished_at=_iso(_now()))
        self._record(run_id, "cancelled")
        self._after_step_finished(run)
        return True

    def retry_run(self, run_id: str) -> bool:
        run = self.get_run(run_id)
        if not run or run["status"] not in {"failed", "dead", "cancelled", "skipped"}:
            return False
        self._set_status(
            run_id, "queued", attempt=0, error=None, run_at=_iso(_now()), finished_at=None
        )
        self._record(run_id, "requeued", {"by": "operator"})
        if run.get("workflow_id"):
            with self._connect() as conn:
                conn.execute(
                    "UPDATE workflows SET status = 'running', updated_at = ? WHERE id = ?",
                    (_iso(_now()), run["workflow_id"]),
                )
        return True

    def emit_event(self, name: str, payload: Any = None) -> int:
        now = _iso(_now())
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO events (name, payload, created_at) VALUES (?, ?, ?)",
                (name, json.dumps(_jsonable(payload or {})), now),
            )
            waiting = conn.execute(
                "SELECT id FROM runs WHERE status = 'waiting' AND waiting_for = ?", (name,)
            ).fetchall()
            conn.execute(
                "UPDATE runs SET status = 'queued', waiting_for = NULL, event_payload = ?, run_at = ?, updated_at = ? WHERE status = 'waiting' AND waiting_for = ?",
                (json.dumps(_jsonable(payload or {})), now, now, name),
            )
        for row in waiting:
            self._record(row["id"], "event_received", {"event": name})
        return len(waiting)

    def recover_expired_leases(self, now: datetime | None = None) -> int:
        moment = now or _now()
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT id FROM runs WHERE status = 'running' AND lease_expires_at IS NOT NULL AND lease_expires_at < ?",
                (_iso(moment),),
            ).fetchall()
            conn.execute(
                "UPDATE runs SET status = 'queued', worker_id = NULL, lease_expires_at = NULL, run_at = ?, updated_at = ? WHERE status = 'running' AND lease_expires_at IS NOT NULL AND lease_expires_at < ?",
                (_iso(moment), _iso(moment), _iso(moment)),
            )
        for row in rows:
            self._record(row["id"], "lease_recovered")
        return len(rows)

    # ------------------------------------------------------------------
    # schedules
    # ------------------------------------------------------------------
    def add_schedule(
        self, name: str, task_name: str, cron: str, payload: Any = None, *, now: datetime | None = None
    ) -> str:
        expression = CronExpression(cron)
        schedule_id = uuid.uuid4().hex[:16]
        moment = now or _now()
        with self._connect() as conn:
            existing = conn.execute("SELECT id FROM schedules WHERE name = ?", (name,)).fetchone()
            if existing:
                conn.execute(
                    "UPDATE schedules SET task_name = ?, cron = ?, payload = ?, next_run_at = ?, enabled = 1 WHERE id = ?",
                    (task_name, expression.expression, json.dumps(_jsonable(payload or {})),
                     _iso(expression.next_after(moment)), existing["id"]),
                )
                return existing["id"]
            conn.execute(
                "INSERT INTO schedules (id, name, task_name, cron, payload, next_run_at, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (schedule_id, name, task_name, expression.expression,
                 json.dumps(_jsonable(payload or {})), _iso(expression.next_after(moment)), _iso(moment)),
            )
        return schedule_id

    def list_schedules(self) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM schedules ORDER BY name").fetchall()
        result = []
        for row in rows:
            entry = dict(row)
            entry["payload"] = json.loads(entry["payload"])
            entry["enabled"] = bool(entry["enabled"])
            result.append(entry)
        return result

    def tick_schedules(self, now: datetime | None = None) -> list[str]:
        moment = now or _now()
        enqueued: list[str] = []
        for schedule in self.list_schedules():
            if not schedule["enabled"]:
                continue
            next_run = _parse(schedule["next_run_at"])
            if next_run and next_run <= moment:
                run_id = self.enqueue(
                    schedule["task_name"],
                    schedule["payload"],
                    idempotency_key=f"schedule:{schedule['id']}:{schedule['next_run_at']}",
                )
                enqueued.append(run_id)
                expression = CronExpression(schedule["cron"])
                with self._connect() as conn:
                    conn.execute(
                        "UPDATE schedules SET last_run_at = ?, next_run_at = ? WHERE id = ?",
                        (_iso(moment), _iso(expression.next_after(moment)), schedule["id"]),
                    )
        return enqueued

    # ------------------------------------------------------------------
    # worker
    # ------------------------------------------------------------------
    def _resolve_payload(self, run: dict) -> Any:
        payload = run["payload"]
        if not run.get("workflow_id"):
            return payload
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT step_id, output FROM runs WHERE workflow_id = ?", (run["workflow_id"],)
            ).fetchall()
        outputs = {
            row["step_id"]: json.loads(row["output"]) if row["output"] else None
            for row in rows
        }

        def resolve(value: Any) -> Any:
            if isinstance(value, dict) and "$from" in value:
                source = outputs.get(value["$from"])
                field_name = value.get("field")
                if field_name and isinstance(source, dict):
                    return source.get(field_name)
                return source
            if isinstance(value, dict):
                return {key: resolve(item) for key, item in value.items()}
            if isinstance(value, list):
                return [resolve(item) for item in value]
            return value

        return resolve(payload)

    def _claim(self, worker_id: str, lease_seconds: float, now: datetime) -> dict | None:
        with self._lock, self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            candidates = conn.execute(
                """
                SELECT * FROM runs
                WHERE status IN ('queued', 'sleeping') AND run_at <= ?
                ORDER BY priority DESC, created_at ASC
                LIMIT 100
                """,
                (_iso(now),),
            ).fetchall()
            chosen = None
            for row in candidates:
                definition = self.tasks.get(row["task_name"])
                if definition and definition.concurrency_limit and row["concurrency_key"]:
                    running = conn.execute(
                        "SELECT COUNT(*) AS total FROM runs WHERE status = 'running' AND task_name = ? AND concurrency_key = ?",
                        (row["task_name"], row["concurrency_key"]),
                    ).fetchone()["total"]
                    if running >= definition.concurrency_limit:
                        continue
                if definition and definition.rate_limit:
                    count, window = definition.rate_limit
                    since = _iso(now - timedelta(seconds=window))
                    started = conn.execute(
                        "SELECT COUNT(*) AS total FROM history WHERE event = 'started' AND created_at >= ? AND run_id IN (SELECT id FROM runs WHERE task_name = ?)",
                        (since, row["task_name"]),
                    ).fetchone()["total"]
                    if started >= count:
                        continue
                chosen = row
                break
            if chosen is None:
                conn.execute("COMMIT")
                return None
            lease = _iso(now + timedelta(seconds=lease_seconds))
            conn.execute(
                """
                UPDATE runs SET status = 'running', attempt = attempt + 1,
                    worker_id = ?, lease_expires_at = ?, started_at = ?, updated_at = ?
                WHERE id = ?
                """,
                (worker_id, lease, _iso(now), _iso(now), chosen["id"]),
            )
            conn.execute("COMMIT")
            row = conn.execute("SELECT * FROM runs WHERE id = ?", (chosen["id"],)).fetchone()
        run = self._run_dict(row)
        self._record(run["id"], "started", {"worker": worker_id, "attempt": run["attempt"]})
        return run

    def _backoff_delay(self, run: dict) -> float:
        base = run["backoff_seconds"] * (2 ** max(0, run["attempt"] - 1))
        digest = hashlib.sha256(run["id"].encode()).hexdigest()
        jitter = (int(digest[:4], 16) % 100) / 100.0
        return min(300.0, base + jitter * min(1.0, base))

    def _execute(self, run: dict) -> str:
        definition = self.tasks.get(run["task_name"])
        if definition is None:
            self._set_status(
                run["id"], "dead", error=f"unknown task {run['task_name']}",
                finished_at=_iso(_now()), lease_expires_at=None,
            )
            self._record(run["id"], "dead", {"reason": "unknown task"})
            self._after_step_finished(run)
            return "dead"
        context = TaskContext(
            engine=self,
            run_id=run["id"],
            attempt=run["attempt"],
            state=dict(run.get("state") or {}),
            event_payload=run.get("event_payload"),
        )
        payload = self._resolve_payload(run)
        try:
            import inspect

            arity = len(inspect.signature(definition.func).parameters)
            output = definition.func(context, payload) if arity >= 2 else definition.func(payload)
            if isinstance(output, DurableSleep):
                raise output
            if isinstance(output, WaitForEvent):
                raise output
            output = _jsonable(output)
        except DurableSleep as pause:
            wake = _now() + timedelta(seconds=pause.seconds)
            self._set_status(
                run["id"], "sleeping", run_at=_iso(wake), lease_expires_at=None,
                state=json.dumps(context.state),
            )
            self._record(run["id"], "sleeping", {"seconds": pause.seconds, "wake_at": _iso(wake)})
            return "sleeping"
        except WaitForEvent as pause:
            self._set_status(
                run["id"], "waiting", waiting_for=pause.event_name,
                lease_expires_at=None, state=json.dumps(context.state),
            )
            self._record(run["id"], "waiting", {"event": pause.event_name})
            return "waiting"
        except Exception as exc:  # task failures are data, not worker crashes
            message = f"{type(exc).__name__}: {exc}"
            if run["attempt"] <= run["max_retries"]:
                delay = self._backoff_delay(run)
                retry_at = _now() + timedelta(seconds=delay)
                self._set_status(
                    run["id"], "queued", error=message, run_at=_iso(retry_at),
                    lease_expires_at=None, state=json.dumps(context.state),
                )
                self._record(
                    run["id"], "retry_scheduled",
                    {"attempt": run["attempt"], "delay_seconds": round(delay, 3), "error": message},
                )
                return "queued"
            self._set_status(
                run["id"], "dead", error=message, finished_at=_iso(_now()),
                lease_expires_at=None, state=json.dumps(context.state),
            )
            self._record(run["id"], "dead", {"error": message})
            self._after_step_finished(run)
            return "dead"
        self._set_status(
            run["id"], "succeeded", output=json.dumps(output), error=None,
            finished_at=_iso(_now()), lease_expires_at=None,
            state=json.dumps(context.state),
        )
        self._record(run["id"], "succeeded", {"attempt": run["attempt"]})
        self._after_step_finished(run)
        return "succeeded"

    def run_once(self, worker_id: str = "worker", lease_seconds: float = 60) -> dict | None:
        self.recover_expired_leases()
        self.tick_schedules()
        run = self._claim(worker_id, lease_seconds, _now())
        if run is None:
            return None
        status = self._execute(run)
        result = self.get_run(run["id"]) or run
        result["result_status"] = status
        return result

    def run_worker(
        self,
        *,
        worker_id: str = "worker",
        slots: int = 4,
        max_tasks: int | None = None,
        lease_seconds: float = 60,
        idle_sleep_seconds: float = 0.05,
        stop_when_idle: bool = True,
    ) -> dict:
        """Drain ready work with a fixed number of worker slots."""
        slots = max(1, slots)
        completed = 0
        outcomes: dict[str, int] = {}
        while max_tasks is None or completed < max_tasks:
            self.recover_expired_leases()
            self.tick_schedules()
            batch: list[dict] = []
            room = slots if max_tasks is None else min(slots, max_tasks - completed)
            for _ in range(room):
                run = self._claim(worker_id, lease_seconds, _now())
                if run is None:
                    break
                batch.append(run)
            if not batch:
                if stop_when_idle:
                    break
                time.sleep(idle_sleep_seconds)
                continue
            if len(batch) == 1:
                statuses = [self._execute(batch[0])]
            else:
                with ThreadPoolExecutor(max_workers=len(batch)) as pool:
                    statuses = list(pool.map(self._execute, batch))
            for status in statuses:
                outcomes[status] = outcomes.get(status, 0) + 1
            completed += len(batch)
        return {"completed": completed, "outcomes": outcomes, "stats": self.stats()}
