# ForgeFlow

Durable background tasks and workflows for Python agents with retries DAGs schedules and a live dashboard.

Built by Aryanmouli Cherupalli.

ForgeFlow is a small orchestration engine for the work that happens after the request ends: agent pipelines, report builders, sync jobs, approval flows and anything else that must survive a crash, a restart or a flaky network. One SQLite file is the whole durability layer. No broker to run, no server to babysit, no third party dependencies.

## Why ForgeFlow

Task queues usually forget a job the moment it starts. ForgeFlow remembers everything: every attempt, every checkpoint, every result and every failure stays in the store, so operators can see exactly what happened and replay what did not finish.

* Background tasks with priority, delay and idempotency keys
* Automatic retries with exponential backoff and a dead letter state
* DAG workflows where steps wait for dependencies and receive upstream outputs
* Durable checkpoints and memoized steps, so a retry never pays twice for finished work
* Durable sleep and event waits for approvals and long pauses
* Cron schedules with a real five field parser
* Worker slots, per key concurrency limits and per task rate limits
* Lease based crash recovery when a worker dies mid flight
* A live dashboard plus JSON endpoints for runs, stats and schedules
* A full history timeline on every run

## Quick start

```bash
python -m forgeflow demo
python -m forgeflow --db work.db stats
python -m forgeflow --db work.db serve --port 8765
```

The demo runs a four step agent brief pipeline, a task that fails twice and recovers, a checkpointed task that crashes after its first step, and an hourly schedule. Then open the dashboard to watch every run.

## Your own tasks

```python
from forgeflow import ForgeFlow

app = ForgeFlow("work.db")

@app.task(retries=3, backoff_seconds=2, priority=5)
def fetch_notes(ctx, payload):
    notes = ctx.step("download", lambda: ["pricing notes", "launch notes"])
    return {"notes": notes}

@app.task(retries=2)
def write_brief(ctx, payload):
    return {"brief": f"{len(payload['notes'])} notes ready."}

workflow_id = app.enqueue_workflow(
    "launch brief",
    [
        {"id": "fetch", "task": "fetch_notes", "payload": {}},
        {
            "id": "brief",
            "task": "write_brief",
            "depends_on": ["fetch"],
            "payload": {"notes": {"$from": "fetch", "field": "notes"}},
        },
    ],
)
print(app.run_worker(slots=4))
print(app.get_workflow(workflow_id)["status"])
```

A complete runnable version lives in `examples/custom_tasks.py`, and the same pipeline as data lives in `examples/agent_pipeline.json`.

## Core ideas

### Durable steps

`ctx.step(name, func)` runs the function once ever for that run and stores the result. If the worker crashes after the step, the retry reads the stored result instead of running the function again. `ctx.checkpoint(key, value)` persists any JSON value into the run state.

### Pauses that survive restarts

`ctx.sleep(seconds)` parks the run in a sleeping state and wakes it later. `ctx.wait_for_event(name)` parks it until `app.emit_event(name, payload)` arrives, which is how human approvals fit into a pipeline without holding a thread.

### Workflows as graphs

Steps declare `depends_on`. A step stays blocked until every dependency succeeds, then becomes ready. If a dependency dies, dependents are skipped and the workflow reports failed. Payload values of the form `{"$from": "step_id", "field": "name"}` are replaced with the upstream step output at claim time.

### Fair and safe execution

Priority decides who goes first. A concurrency key with a limit keeps one tenant from flooding the workers. A rate limit caps how often a task may start inside a window. Every claim carries a lease; when a worker dies, the lease expires and the next worker recovers the run automatically.

## Command line

```bash
python -m forgeflow --db work.db enqueue upper_text --payload '{"text": "hello"}'
python -m forgeflow --db work.db workflow examples/agent_pipeline.json
python -m forgeflow --db work.db validate examples/agent_pipeline.json
python -m forgeflow --db work.db worker --slots 4
python -m forgeflow --db work.db list --status dead
python -m forgeflow --db work.db show RUN_ID
python -m forgeflow --db work.db retry RUN_ID
python -m forgeflow --db work.db cancel RUN_ID
python -m forgeflow --db work.db emit approval --payload '{"by": "aryan"}'
python -m forgeflow --db work.db schedule hourly echo "0 * * * *" --payload '{"echo": "tick"}'
python -m forgeflow --db work.db schedules
python -m forgeflow --db work.db tick
python -m forgeflow --db work.db doctor
```

## Dashboard

`serve` starts a dependency free web page showing run counts, recent runs with status and errors, and every schedule with its next run time. The same data is available as JSON at `/api/stats` and `/api/runs`.

## Tests

```bash
python -m unittest discover -s tests -v
```

## Design notes

ForgeFlow keeps the whole engine in the Python standard library: SQLite for durability, threads for worker slots, and a tiny HTTP server for the dashboard. That makes it easy to embed inside an agent service, a small backend or a personal automation box, and easy to read end to end before trusting it with real work.

## License

MIT. Copyright (c) Aryanmouli Cherupalli.
