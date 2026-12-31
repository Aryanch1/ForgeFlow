"""Built in example tasks and a ready made agent pipeline.

These exist so the command line works the moment it is installed.
Real projects register their own functions with the task decorator.
"""

from __future__ import annotations

import re
from collections import Counter

from .engine import ForgeFlow, TaskContext

STOP_WORDS = {
    "a", "an", "and", "are", "as", "at", "be", "by", "for", "from",
    "in", "is", "it", "of", "on", "or", "that", "the", "this", "to",
    "was", "were", "will", "with",
}


def _text(payload) -> str:
    if isinstance(payload, dict):
        return str(payload.get("text", ""))
    return str(payload or "")


def register_builtins(app: ForgeFlow) -> ForgeFlow:
    @app.task("echo", retries=0)
    def echo(ctx: TaskContext, payload):
        return {"echo": payload}

    @app.task("upper_text", retries=0)
    def upper_text(ctx: TaskContext, payload):
        return {"text": _text(payload).upper()}

    @app.task("word_count", retries=0)
    def word_count(ctx: TaskContext, payload):
        words = re.findall(r"[A-Za-z0-9']+", _text(payload))
        return {"words": len(words), "characters": len(_text(payload))}

    @app.task("summarize", retries=1)
    def summarize(ctx: TaskContext, payload):
        text = _text(payload)
        sentences = [part.strip() for part in re.split(r"(?<=[.!?])\s+", text) if part.strip()]
        frequency = Counter(
            word.lower()
            for word in re.findall(r"[A-Za-z']+", text)
            if word.lower() not in STOP_WORDS
        )
        ranked = sorted(
            sentences,
            key=lambda sentence: sum(
                frequency[word.lower()]
                for word in re.findall(r"[A-Za-z']+", sentence)
                if word.lower() not in STOP_WORDS
            ),
            reverse=True,
        )
        chosen = ranked[:2]
        summary = " ".join(sentence for sentence in sentences if sentence in chosen)
        keywords = [word for word, _ in frequency.most_common(5)]
        return {"summary": summary, "keywords": keywords, "sentences": len(sentences)}

    @app.task("score_brief", retries=0)
    def score_brief(ctx: TaskContext, payload):
        summary = str(payload.get("summary", "")) if isinstance(payload, dict) else ""
        keywords = payload.get("keywords", []) if isinstance(payload, dict) else []
        score = min(10, len(keywords) * 2 + (2 if len(summary) > 80 else 0))
        verdict = "strong" if score >= 8 else "usable" if score >= 5 else "thin"
        return {"score": score, "verdict": verdict}

    @app.task("merge_report", retries=0)
    def merge_report(ctx: TaskContext, payload):
        payload = payload if isinstance(payload, dict) else {}
        summary = payload.get("summary", "")
        score = payload.get("score", {})
        counts = payload.get("counts", {})
        report = (
            f"Brief score {score.get('score', 0)} of 10 ({score.get('verdict', 'unknown')}). "
            f"Source length {counts.get('words', 0)} words. {summary}"
        ).strip()
        return {"report": report}

    @app.task("flaky_demo", retries=3, backoff_seconds=0)
    def flaky_demo(ctx: TaskContext, payload):
        failures = int(payload.get("failures", 1)) if isinstance(payload, dict) else 1
        if ctx.attempt <= failures:
            raise RuntimeError(f"planned failure on attempt {ctx.attempt}")
        return {"recovered_on_attempt": ctx.attempt}

    @app.task("checkpoint_demo", retries=3, backoff_seconds=0)
    def checkpoint_demo(ctx: TaskContext, payload):
        gathered = ctx.step("gather", lambda: {"items": ["alpha", "beta", "gamma"]})
        if ctx.attempt == 1:
            raise RuntimeError("planned crash after the gather step")
        return {"items": gathered["items"], "gather_ran_once": True}

    @app.task("approval_demo", retries=0)
    def approval_demo(ctx: TaskContext, payload):
        if not ctx.event_payload:
            ctx.wait_for_event("approval")
        return {"approved": True, "decision": ctx.event_payload}

    return app


DEMO_TEXT = (
    "Durable workflows keep agent work alive through crashes and restarts. "
    "A durable queue records every attempt, checkpoint and result in one place. "
    "Retries with backoff turn a flaky network call into a routine recovery. "
    "Dashboards show operators exactly which step failed and why it failed. "
    "Teams ship faster when background work is visible, replayable and safe."
)


def demo_workflow_steps(text: str = DEMO_TEXT) -> list[dict]:
    return [
        {"id": "summarize", "task": "summarize", "payload": {"text": text}},
        {"id": "count", "task": "word_count", "payload": {"text": text}},
        {
            "id": "score",
            "task": "score_brief",
            "depends_on": ["summarize"],
            "payload": {
                "summary": {"$from": "summarize", "field": "summary"},
                "keywords": {"$from": "summarize", "field": "keywords"},
            },
        },
        {
            "id": "report",
            "task": "merge_report",
            "depends_on": ["summarize", "count", "score"],
            "payload": {
                "summary": {"$from": "summarize", "field": "summary"},
                "counts": {"$from": "count"},
                "score": {"$from": "score"},
            },
        },
    ]
