# ForgeFlow skill

Use ForgeFlow when a job must keep running after the request ends, survive a restart, retry safely, wait for a human approval, or run on a schedule.

## Run the demo

```bash
python -m forgeflow demo
python -m forgeflow --db forgeflow.db stats
```

## Enqueue and drain work

```bash
python -m forgeflow --db work.db enqueue upper_text --payload '{"text": "hello"}'
python -m forgeflow --db work.db worker --slots 4
python -m forgeflow --db work.db list --status dead
python -m forgeflow --db work.db show RUN_ID
python -m forgeflow --db work.db retry RUN_ID
```

## Rules for agents

* Give every externally triggered enqueue an idempotency key.
* Wrap expensive or paid calls in `ctx.step` so retries reuse the stored result.
* Use `ctx.wait_for_event` for approvals instead of polling in a loop.
* Check `stats` and the dead list before reporting a pipeline healthy.
* Validate a workflow file with the `validate` command before enqueueing it.
