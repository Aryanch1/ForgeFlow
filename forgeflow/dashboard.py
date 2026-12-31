"""A dependency free monitoring page and JSON endpoint."""

from __future__ import annotations

import html
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .engine import ForgeFlow

STATUS_COLORS = {
    "succeeded": "#1a7f4b",
    "running": "#2563eb",
    "queued": "#b45309",
    "blocked": "#6b7280",
    "sleeping": "#7c3aed",
    "waiting": "#7c3aed",
    "dead": "#b91c1c",
    "failed": "#b91c1c",
    "cancelled": "#6b7280",
    "skipped": "#6b7280",
}


def render_dashboard(app: ForgeFlow) -> str:
    stats = app.stats()
    cards = "".join(
        f'<div class="card"><strong>{count}</strong><span>{html.escape(status)}</span></div>'
        for status, count in stats["runs"].items()
        if count
    ) or '<div class="card"><strong>0</strong><span>runs yet</span></div>'
    rows = []
    for run in app.list_runs(limit=100):
        color = STATUS_COLORS.get(run["status"], "#374151")
        rows.append(
            "<tr>"
            f"<td><code>{html.escape(run['id'])}</code></td>"
            f"<td>{html.escape(run['task_name'])}</td>"
            f'<td><span class="pill" style="background:{color}">{html.escape(run["status"])}</span></td>'
            f"<td>{run['attempt']}</td>"
            f"<td>{run['priority']}</td>"
            f"<td>{html.escape(run.get('step_id') or '')}</td>"
            f"<td>{html.escape(run.get('error') or '')}</td>"
            f"<td>{html.escape(run['updated_at'])}</td>"
            "</tr>"
        )
    schedule_rows = "".join(
        "<tr>"
        f"<td>{html.escape(item['name'])}</td>"
        f"<td>{html.escape(item['task_name'])}</td>"
        f"<td><code>{html.escape(item['cron'])}</code></td>"
        f"<td>{html.escape(item['next_run_at'])}</td>"
        "</tr>"
        for item in app.list_schedules()
    )
    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>ForgeFlow dashboard</title>
<style>
body {{ font-family: system-ui, sans-serif; margin: 2rem; color: #111827; background: #f8fafc; }}
h1 {{ margin-bottom: .25rem; }} .sub {{ color: #4b5563; margin-top: 0; }}
.cards {{ display: flex; flex-wrap: wrap; gap: .75rem; margin: 1.25rem 0; }}
.card {{ background: white; border: 1px solid #e5e7eb; border-radius: 12px; padding: 1rem 1.25rem; min-width: 110px; }}
.card strong {{ display: block; font-size: 1.8rem; }} .card span {{ color: #6b7280; text-transform: capitalize; }}
table {{ width: 100%; border-collapse: collapse; background: white; border: 1px solid #e5e7eb; }}
th, td {{ text-align: left; padding: .55rem .7rem; border-bottom: 1px solid #eef2f7; font-size: .92rem; }}
.pill {{ color: white; border-radius: 999px; padding: .15rem .6rem; font-size: .8rem; }}
section {{ margin-top: 2rem; }} .wrap {{ overflow-x: auto; }}
</style>
</head>
<body>
<h1>ForgeFlow</h1>
<p class="sub">Durable tasks and workflows by Aryanmouli Cherupalli. {stats['total_runs']} runs recorded.</p>
<div class="cards">{cards}</div>
<section><h2>Recent runs</h2><div class="wrap"><table>
<thead><tr><th>Run</th><th>Task</th><th>Status</th><th>Attempts</th><th>Priority</th><th>Step</th><th>Error</th><th>Updated</th></tr></thead>
<tbody>{''.join(rows) or '<tr><td colspan="8">No runs yet.</td></tr>'}</tbody>
</table></div></section>
<section><h2>Schedules</h2><div class="wrap"><table>
<thead><tr><th>Name</th><th>Task</th><th>Cron</th><th>Next run</th></tr></thead>
<tbody>{schedule_rows or '<tr><td colspan="4">No schedules yet.</td></tr>'}</tbody>
</table></div></section>
</body>
</html>"""


def serve(app: ForgeFlow, host: str = "127.0.0.1", port: int = 8765) -> None:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802 - http.server naming
            if self.path.startswith("/api/stats"):
                body = json.dumps(app.stats(), indent=2).encode()
                content_type = "application/json"
            elif self.path.startswith("/api/runs"):
                body = json.dumps(app.list_runs(limit=100), indent=2, default=str).encode()
                content_type = "application/json"
            elif self.path in ("/", "/index.html"):
                body = render_dashboard(app).encode()
                content_type = "text/html; charset=utf-8"
            else:
                self.send_response(404)
                self.end_headers()
                self.wfile.write(b"not found")
                return
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format, *args):  # keep the console quiet
            return

    server = ThreadingHTTPServer((host, port), Handler)
    print(f"ForgeFlow dashboard at http://{host}:{port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        server.shutdown()
