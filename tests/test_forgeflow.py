import json
import sys
import tempfile
import threading
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from forgeflow import CronError, CronExpression, ForgeFlow, register_builtins
from forgeflow.cli import main as cli_main
from forgeflow.dashboard import render_dashboard
from forgeflow.tasks import demo_workflow_steps


class ForgeFlowTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = str(Path(self.tmp.name) / "test.db")
        self.app = register_builtins(ForgeFlow(self.db))

    def tearDown(self):
        self.tmp.cleanup()

    def test_enqueue_and_run(self):
        run_id = self.app.enqueue("upper_text", {"text": "hello forge"})
        result = self.app.run_worker()
        self.assertEqual(result["completed"], 1)
        run = self.app.get_run(run_id)
        self.assertEqual(run["status"], "succeeded")
        self.assertEqual(run["output"], {"text": "HELLO FORGE"})

    def test_priority_order(self):
        order = []

        @self.app.task("record", retries=0)
        def record(ctx, payload):
            order.append(payload["name"])
            return payload["name"]

        self.app.enqueue("record", {"name": "low"}, priority=1)
        self.app.enqueue("record", {"name": "high"}, priority=9)
        self.app.enqueue("record", {"name": "mid"}, priority=5)
        self.app.run_worker(slots=1)
        self.assertEqual(order, ["high", "mid", "low"])

    def test_delayed_task_waits(self):
        run_id = self.app.enqueue("echo", {"x": 1}, delay_seconds=3600)
        result = self.app.run_worker()
        self.assertEqual(result["completed"], 0)
        self.assertEqual(self.app.get_run(run_id)["status"], "queued")

    def test_idempotency_key_dedupes(self):
        first = self.app.enqueue("echo", {"x": 1}, idempotency_key="order-42")
        second = self.app.enqueue("echo", {"x": 2}, idempotency_key="order-42")
        self.assertEqual(first, second)
        self.assertEqual(self.app.stats()["total_runs"], 1)

    def test_retries_then_success(self):
        run_id = self.app.enqueue("flaky_demo", {"failures": 2})
        self.app.run_worker()
        run = self.app.get_run(run_id)
        self.assertEqual(run["status"], "succeeded")
        self.assertEqual(run["attempt"], 3)
        events = [entry["event"] for entry in self.app.history(run_id)]
        self.assertEqual(events.count("retry_scheduled"), 2)

    def test_dead_after_retries_and_operator_retry(self):
        @self.app.task("always_fails", retries=1, backoff_seconds=0)
        def always_fails(ctx, payload):
            raise RuntimeError("nope")

        run_id = self.app.enqueue("always_fails", {})
        self.app.run_worker()
        self.assertEqual(self.app.get_run(run_id)["status"], "dead")
        self.assertTrue(self.app.retry_run(run_id))
        self.assertEqual(self.app.get_run(run_id)["status"], "queued")
        self.assertEqual(self.app.get_run(run_id)["attempt"], 0)

    def test_unknown_task_goes_dead(self):
        run_id = self.app.enqueue("missing_task", {})
        self.app.run_worker()
        run = self.app.get_run(run_id)
        self.assertEqual(run["status"], "dead")
        self.assertIn("unknown task", run["error"])

    def test_checkpoint_step_runs_once_across_retry(self):
        run_id = self.app.enqueue("checkpoint_demo", {})
        self.app.run_worker()
        run = self.app.get_run(run_id)
        self.assertEqual(run["status"], "succeeded")
        self.assertEqual(run["attempt"], 2)
        self.assertEqual(run["state"]["step:gather"]["items"], ["alpha", "beta", "gamma"])

    def test_state_survives_new_engine_instance(self):
        run_id = self.app.enqueue("echo", {"kept": True})
        reopened = register_builtins(ForgeFlow(self.db))
        reopened.run_worker()
        self.assertEqual(reopened.get_run(run_id)["output"], {"echo": {"kept": True}})

    def test_workflow_dag_with_payload_refs(self):
        workflow_id = self.app.enqueue_workflow("brief", demo_workflow_steps())
        self.app.run_worker(slots=2)
        workflow = self.app.get_workflow(workflow_id)
        self.assertEqual(workflow["status"], "succeeded")
        report = next(s for s in workflow["steps"] if s["step_id"] == "report")
        self.assertIn("Brief score", report["output"]["report"])

    def test_workflow_failure_skips_dependents(self):
        @self.app.task("boom", retries=0)
        def boom(ctx, payload):
            raise RuntimeError("boom")

        workflow_id = self.app.enqueue_workflow(
            "failing",
            [
                {"id": "first", "task": "boom"},
                {"id": "second", "task": "echo", "depends_on": ["first"]},
                {"id": "third", "task": "echo", "depends_on": ["second"]},
            ],
        )
        self.app.run_worker()
        workflow = self.app.get_workflow(workflow_id)
        self.assertEqual(workflow["status"], "failed")
        statuses = {s["step_id"]: s["status"] for s in workflow["steps"]}
        self.assertEqual(statuses, {"first": "dead", "second": "skipped", "third": "skipped"})

    def test_validate_steps_rejects_cycle(self):
        with self.assertRaises(ValueError):
            ForgeFlow.validate_steps(
                [
                    {"id": "a", "task": "echo", "depends_on": ["b"]},
                    {"id": "b", "task": "echo", "depends_on": ["a"]},
                ]
            )

    def test_validate_steps_rejects_unknown_dependency(self):
        with self.assertRaises(ValueError):
            ForgeFlow.validate_steps([{"id": "a", "task": "echo", "depends_on": ["ghost"]}])

    def test_validate_steps_order(self):
        order = ForgeFlow.validate_steps(demo_workflow_steps())
        self.assertLess(order.index("summarize"), order.index("score"))
        self.assertLess(order.index("score"), order.index("report"))
        self.assertLess(order.index("count"), order.index("report"))

    def test_cancel_queued_run(self):
        run_id = self.app.enqueue("echo", {})
        self.assertTrue(self.app.cancel(run_id))
        self.assertEqual(self.app.run_worker()["completed"], 0)
        self.assertEqual(self.app.get_run(run_id)["status"], "cancelled")

    def test_event_wait_and_wake(self):
        run_id = self.app.enqueue("approval_demo", {})
        self.app.run_worker()
        self.assertEqual(self.app.get_run(run_id)["status"], "waiting")
        self.assertEqual(self.app.emit_event("approval", {"by": "aryan"}), 1)
        self.app.run_worker()
        run = self.app.get_run(run_id)
        self.assertEqual(run["status"], "succeeded")
        self.assertEqual(run["output"]["decision"], {"by": "aryan"})

    def test_durable_sleep_pauses_then_resumes(self):
        @self.app.task("napper", retries=0)
        def napper(ctx, payload):
            if ctx.attempt == 1:
                ctx.sleep(0.05)
            return {"awake": True}

        run_id = self.app.enqueue("napper", {})
        self.app.run_once()
        self.assertEqual(self.app.get_run(run_id)["status"], "sleeping")
        time.sleep(0.08)
        self.app.run_worker()
        self.assertEqual(self.app.get_run(run_id)["status"], "succeeded")

    def test_expired_lease_recovers_crashed_run(self):
        run_id = self.app.enqueue("echo", {"x": 1})
        past = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
        with self.app._connect() as conn:
            conn.execute(
                "UPDATE runs SET status = 'running', lease_expires_at = ? WHERE id = ?",
                (past, run_id),
            )
        self.assertEqual(self.app.recover_expired_leases(), 1)
        self.app.run_worker()
        self.assertEqual(self.app.get_run(run_id)["status"], "succeeded")

    def test_concurrency_limit_per_key(self):
        started = []
        release = threading.Event()

        @self.app.task("limited", retries=0, concurrency_limit=1)
        def limited(ctx, payload):
            started.append(payload["name"])
            release.wait(timeout=2)
            return payload["name"]

        self.app.enqueue("limited", {"name": "one"}, concurrency_key="tenant-a")
        self.app.enqueue("limited", {"name": "two"}, concurrency_key="tenant-a")
        worker = threading.Thread(target=lambda: self.app.run_worker(slots=2, max_tasks=1))
        worker.start()
        deadline = time.time() + 2
        while not started and time.time() < deadline:
            time.sleep(0.01)
        self.assertEqual(len(started), 1)
        release.set()
        worker.join(timeout=3)
        self.assertFalse(worker.is_alive())

    def test_rate_limit_defers_extra_starts(self):
        @self.app.task("throttled", retries=0, rate_limit=(1, 3600))
        def throttled(ctx, payload):
            return {"ok": True}

        self.app.enqueue("throttled", {})
        self.app.enqueue("throttled", {})
        result = self.app.run_worker(slots=1)
        self.assertEqual(result["completed"], 1)
        self.assertEqual(self.app.stats()["runs"]["queued"], 1)

    def test_schedule_tick_enqueues_once(self):
        now = datetime(2026, 12, 31, 9, 0, tzinfo=timezone.utc)
        self.app.add_schedule("hourly", "echo", "30 * * * *", {"x": 1}, now=now)
        self.assertEqual(self.app.tick_schedules(now + timedelta(minutes=10)), [])
        enqueued = self.app.tick_schedules(now + timedelta(minutes=31))
        self.assertEqual(len(enqueued), 1)
        self.assertEqual(self.app.tick_schedules(now + timedelta(minutes=32)), [])
        schedule = self.app.list_schedules()[0]
        self.assertEqual(schedule["next_run_at"], "2026-12-31T10:30:00+00:00")

    def test_cron_next_after_weekday_range(self):
        expression = CronExpression("*/15 9-17 * * 1-5")
        friday = datetime(2026, 1, 2, 17, 50, tzinfo=timezone.utc)  # a Friday
        self.assertEqual(
            expression.next_after(friday),
            datetime(2026, 1, 5, 9, 0, tzinfo=timezone.utc),  # the next Monday
        )

    def test_cron_rejects_bad_expression(self):
        with self.assertRaises(CronError):
            CronExpression("61 * * * *")
        with self.assertRaises(CronError):
            CronExpression("* * * *")

    def test_cron_sunday_alias(self):
        expression = CronExpression("0 8 * * 7")
        saturday = datetime(2026, 1, 3, 9, 0, tzinfo=timezone.utc)
        self.assertEqual(
            expression.next_after(saturday),
            datetime(2026, 1, 4, 8, 0, tzinfo=timezone.utc),
        )

    def test_history_records_lifecycle(self):
        run_id = self.app.enqueue("echo", {})
        self.app.run_worker()
        events = [entry["event"] for entry in self.app.history(run_id)]
        self.assertEqual(events, ["enqueued", "started", "succeeded"])

    def test_stats_counts(self):
        self.app.enqueue("echo", {})
        self.app.enqueue("echo", {}, delay_seconds=3600)
        self.app.run_worker()
        stats = self.app.stats()
        self.assertEqual(stats["runs"]["succeeded"], 1)
        self.assertEqual(stats["runs"]["queued"], 1)
        self.assertIn("echo", stats["registered_tasks"])

    def test_dashboard_renders_runs(self):
        self.app.enqueue("echo", {})
        self.app.run_worker()
        page = render_dashboard(self.app)
        self.assertIn("ForgeFlow", page)
        self.assertIn("succeeded", page)
        self.assertIn("echo", page)

    def test_cli_demo_and_validate(self):
        self.assertEqual(cli_main(["--db", self.db, "demo"]), 0)
        example = Path(__file__).resolve().parents[1] / "examples" / "agent_pipeline.json"
        self.assertEqual(cli_main(["--db", self.db, "validate", str(example)]), 0)
        document = json.loads(example.read_text())
        self.assertEqual(len(document["steps"]), 4)

    def test_summarize_keywords(self):
        run_id = self.app.enqueue(
            "summarize",
            {"text": "Agents need durable queues. Durable queues protect agent work. Queues record every attempt."},
        )
        self.app.run_worker()
        output = self.app.get_run(run_id)["output"]
        self.assertIn("durable", output["keywords"])
        self.assertTrue(output["summary"])


if __name__ == "__main__":
    unittest.main()
