"""ForgeFlow command line.

Examples:
    python -m forgeflow demo
    python -m forgeflow --db work.db enqueue upper_text --payload '{"text": "hello"}'
    python -m forgeflow --db work.db worker --slots 4
    python -m forgeflow --db work.db serve --port 8765
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .dashboard import serve
from .engine import ForgeFlow
from .tasks import demo_workflow_steps, register_builtins


def build_app(db_path: str) -> ForgeFlow:
    return register_builtins(ForgeFlow(db_path))


def _print(value) -> None:
    print(json.dumps(value, indent=2, default=str))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="forgeflow", description="Durable tasks and workflows")
    parser.add_argument("--db", default="forgeflow.db", help="SQLite database path")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="run the bundled agent pipeline plus retry and checkpoint demos")
    sub.add_parser("doctor", help="check the store and list registered tasks")
    sub.add_parser("stats", help="show run counts by status")

    enqueue = sub.add_parser("enqueue", help="enqueue one built in task")
    enqueue.add_argument("task")
    enqueue.add_argument("--payload", default="{}")
    enqueue.add_argument("--priority", type=int, default=None)
    enqueue.add_argument("--delay", type=float, default=0)
    enqueue.add_argument("--idempotency-key", default=None)
    enqueue.add_argument("--concurrency-key", default=None)

    workflow = sub.add_parser("workflow", help="enqueue a workflow from a JSON file")
    workflow.add_argument("file")
    workflow.add_argument("--name", default=None)

    validate = sub.add_parser("validate", help="validate a workflow JSON file")
    validate.add_argument("file")

    worker = sub.add_parser("worker", help="drain ready work")
    worker.add_argument("--slots", type=int, default=4)
    worker.add_argument("--max-tasks", type=int, default=None)
    worker.add_argument("--worker-id", default="cli")

    listing = sub.add_parser("list", help="list recent runs")
    listing.add_argument("--status", default=None)
    listing.add_argument("--limit", type=int, default=20)

    show = sub.add_parser("show", help="show one run with its history")
    show.add_argument("run_id")

    cancel = sub.add_parser("cancel", help="cancel a queued run")
    cancel.add_argument("run_id")

    retry = sub.add_parser("retry", help="requeue a dead or failed run")
    retry.add_argument("run_id")

    emit = sub.add_parser("emit", help="emit an event and wake waiting runs")
    emit.add_argument("name")
    emit.add_argument("--payload", default="{}")

    schedule = sub.add_parser("schedule", help="add or update a cron schedule")
    schedule.add_argument("name")
    schedule.add_argument("task")
    schedule.add_argument("cron")
    schedule.add_argument("--payload", default="{}")

    sub.add_parser("schedules", help="list schedules")
    sub.add_parser("tick", help="enqueue any due schedules")

    server = sub.add_parser("serve", help="serve the dashboard")
    server.add_argument("--host", default="127.0.0.1")
    server.add_argument("--port", type=int, default=8765)

    args = parser.parse_args(argv)
    app = build_app(args.db)

    try:
        if args.command == "demo":
            workflow_id = app.enqueue_workflow("agent brief pipeline", demo_workflow_steps())
            flaky_id = app.enqueue("flaky_demo", {"failures": 2})
            checkpoint_id = app.enqueue("checkpoint_demo", {})
            app.add_schedule("hourly brief", "echo", "0 * * * *", {"echo": "hourly"})
            result = app.run_worker(worker_id="demo", slots=4)
            workflow_result = app.get_workflow(workflow_id)
            report = next(
                (step["output"]["report"] for step in workflow_result["steps"] if step["step_id"] == "report"),
                "",
            )
            _print(
                {
                    "workflow_id": workflow_id,
                    "workflow_status": workflow_result["status"],
                    "report": report,
                    "flaky_run": app.get_run(flaky_id)["status"],
                    "checkpoint_run": app.get_run(checkpoint_id)["status"],
                    "worker": result,
                }
            )
            return 0 if workflow_result["status"] == "succeeded" else 1
        if args.command == "doctor":
            _print({"ok": True, "db": args.db, **app.stats()})
        elif args.command == "stats":
            _print(app.stats())
        elif args.command == "enqueue":
            run_id = app.enqueue(
                args.task,
                json.loads(args.payload),
                priority=args.priority,
                delay_seconds=args.delay,
                idempotency_key=args.idempotency_key,
                concurrency_key=args.concurrency_key,
            )
            _print({"run_id": run_id})
        elif args.command == "workflow":
            document = json.loads(Path(args.file).read_text(encoding="utf-8"))
            steps = document["steps"] if isinstance(document, dict) else document
            name = args.name or (document.get("name") if isinstance(document, dict) else None) or "workflow"
            _print({"workflow_id": app.enqueue_workflow(name, steps)})
        elif args.command == "validate":
            document = json.loads(Path(args.file).read_text(encoding="utf-8"))
            steps = document["steps"] if isinstance(document, dict) else document
            _print({"ok": True, "order": ForgeFlow.validate_steps(steps)})
        elif args.command == "worker":
            _print(app.run_worker(worker_id=args.worker_id, slots=args.slots, max_tasks=args.max_tasks))
        elif args.command == "list":
            _print(app.list_runs(status=args.status, limit=args.limit))
        elif args.command == "show":
            run = app.get_run(args.run_id)
            if not run:
                print(f"no run {args.run_id}", file=sys.stderr)
                return 1
            _print({"run": run, "history": app.history(args.run_id)})
        elif args.command == "cancel":
            _print({"cancelled": app.cancel(args.run_id)})
        elif args.command == "retry":
            _print({"requeued": app.retry_run(args.run_id)})
        elif args.command == "emit":
            _print({"woken": app.emit_event(args.name, json.loads(args.payload))})
        elif args.command == "schedule":
            _print({"schedule_id": app.add_schedule(args.name, args.task, args.cron, json.loads(args.payload))})
        elif args.command == "schedules":
            _print(app.list_schedules())
        elif args.command == "tick":
            _print({"enqueued": app.tick_schedules()})
        elif args.command == "serve":
            serve(app, host=args.host, port=args.port)
    except (ValueError, KeyError, json.JSONDecodeError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
