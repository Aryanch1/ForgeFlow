"""Register your own tasks and run a small durable pipeline.

Run from the repository root:
    python examples/custom_tasks.py
"""

from forgeflow import ForgeFlow

app = ForgeFlow("example.db")


@app.task(retries=3, backoff_seconds=1, priority=5)
def fetch_notes(ctx, payload):
    notes = ctx.step("download", lambda: ["pricing notes", "launch notes"])
    return {"notes": notes, "topic": payload["topic"]}


@app.task(retries=2, backoff_seconds=1)
def write_brief(ctx, payload):
    notes = payload["notes"]
    return {"brief": f"{len(notes)} notes ready for the launch brief."}


if __name__ == "__main__":
    workflow_id = app.enqueue_workflow(
        "launch brief",
        [
            {"id": "fetch", "task": "fetch_notes", "payload": {"topic": "launch"}},
            {
                "id": "brief",
                "task": "write_brief",
                "depends_on": ["fetch"],
                "payload": {"notes": {"$from": "fetch", "field": "notes"}},
            },
        ],
    )
    print(app.run_worker(slots=2))
    print(app.get_workflow(workflow_id)["status"])
