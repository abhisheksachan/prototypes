import asyncio
import json
import logging
import random
from contextlib import suppress
from datetime import datetime
from typing import AsyncGenerator

from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger("deploy")

app = FastAPI(title="Deployment Log Streaming")


# ── Connection registry ───────────────────────────────────────────────────────
# Plain dict is safe here: asyncio is single-threaded, no locking needed.
# In production this moves to Redis so all server instances share state.

class ConnectionManager:
    def __init__(self):
        self._ws: dict[str, WebSocket] = {}
        self._sse: set[str] = set()

    def add_ws(self, conn_id: str, ws: WebSocket):
        self._ws[conn_id] = ws
        log.info("[WS]  +1 connected    | ws=%d sse=%d  id=%s", len(self._ws), len(self._sse), conn_id)

    def remove_ws(self, conn_id: str):
        self._ws.pop(conn_id, None)
        log.info("[WS]  -1 disconnected | ws=%d sse=%d  id=%s", len(self._ws), len(self._sse), conn_id)

    def add_sse(self, conn_id: str):
        self._sse.add(conn_id)
        log.info("[SSE] +1 connected    | ws=%d sse=%d  id=%s", len(self._ws), len(self._sse), conn_id)

    def remove_sse(self, conn_id: str):
        self._sse.discard(conn_id)
        log.info("[SSE] -1 disconnected | ws=%d sse=%d  id=%s", len(self._ws), len(self._sse), conn_id)

    @property
    def counts(self) -> dict:
        return {"active_ws": len(self._ws), "active_sse": len(self._sse)}


manager = ConnectionManager()


# ── Deployment simulation ─────────────────────────────────────────────────────

DEPLOYMENT_STEPS = [
    ("info",    "🚀 Initializing deployment pipeline"),
    ("info",    "📦 Fetching latest code from repository"),
    ("info",    "🔀 Checking out branch: main (commit: a3f8b2c)"),
    ("info",    "🔍 Verifying commit signature... OK"),
    ("info",    "📥 Installing dependencies"),
    ("info",    "   Running: npm ci --production"),
    ("info",    "   Resolved 847 packages in 3.2s"),
    ("info",    "   No vulnerabilities found"),
    ("info",    "🔨 Building application"),
    ("info",    "   Compiling TypeScript (strict mode)"),
    ("info",    "   Bundling with esbuild..."),
    ("info",    "   Output: dist/ (2.1 MB, gzipped: 680 KB)"),
    ("success", "✅ Build completed (18.4s)"),
    ("info",    "🧪 Running test suite"),
    ("info",    "   Unit tests:        142 passed, 0 failed"),
    ("info",    "   Integration tests:  38 passed, 0 failed"),
    ("warning", "   E2E tests: skipped (SKIP_E2E=true)"),
    ("success", "✅ All tests passed"),
    ("info",    "🐳 Building Docker image"),
    ("info",    "   Image: myapp:a3f8b2c"),
    ("info",    "   Pushing to registry.example.com..."),
    ("info",    "   Layer 1/4: cached"),
    ("info",    "   Layer 2/4: pushed (12.3 MB)"),
    ("info",    "   Layer 3/4: pushed (1.1 MB)"),
    ("info",    "   Layer 4/4: pushed (0.4 MB)"),
    ("success", "✅ Image pushed successfully"),
    ("info",    "🌐 Connecting to cluster: prod-cluster-01"),
    ("info",    "   Updating Helm release: myapp"),
    ("info",    "   Draining old pods..."),
    ("info",    "   Scaling up new pods (0/3 ready)"),
    ("info",    "   Pod myapp-7d9f4b-xkz2p: Running ⟳ health check"),
    ("info",    "   Pod myapp-7d9f4b-q8mwn: Running ⟳ health check"),
    ("info",    "   Pod myapp-7d9f4b-r3vts: Running ⟳ health check"),
    ("info",    "   Pod myapp-7d9f4b-xkz2p: Healthy ✓"),
    ("info",    "   Pod myapp-7d9f4b-q8mwn: Healthy ✓"),
    ("info",    "   Pod myapp-7d9f4b-r3vts: Healthy ✓"),
    ("info",    "   Terminating old pods..."),
    ("info",    "   Updating load balancer routing rules"),
    ("success", "✅ Deployment complete — 3/3 pods healthy"),
    ("success", "🎉 myapp@a3f8b2c is live on prod-cluster-01 (total: 52.1s)"),
]


async def simulate_deployment(resume_from: int = 0) -> AsyncGenerator[tuple[int, dict], None]:
    """Yield (step_index, log_entry) starting from resume_from."""
    for idx, (level, message) in enumerate(DEPLOYMENT_STEPS):
        if idx < resume_from:
            continue
        delay = random.uniform(0.6, 1.4) if not message.startswith("   ") else random.uniform(0.15, 0.5)
        await asyncio.sleep(delay)
        yield idx, {"timestamp": datetime.now().strftime("%H:%M:%S"), "level": level, "message": message}


# ── SSE endpoint ──────────────────────────────────────────────────────────────
#
# SSE wire format per spec (https://html.spec.whatwg.org/multipage/server-sent-events.html):
#
#   id: <n>          ← browser stores this as "last event id"
#   data: <json>     ← the payload
#                    ← blank line = event boundary, browser fires onmessage
#
# On reconnect the browser sends:  Last-Event-ID: <n>
# We read that header and resume from step n+1 — no replaying from zero.

async def sse_event_stream(conn_id: str, resume_from: int) -> AsyncGenerator[str, None]:
    manager.add_sse(conn_id)
    if resume_from > 0:
        log.info("[SSE] resuming from step %d  id=%s", resume_from, conn_id)
    try:
        async for idx, entry in simulate_deployment(resume_from):
            yield f"id: {idx}\ndata: {json.dumps(entry)}\n\n"
        yield 'data: {"done": true}\n\n'
    finally:
        manager.remove_sse(conn_id)


@app.get("/stream/sse")
async def stream_sse(request: Request):
    # Read Last-Event-ID header sent automatically by the browser on reconnect.
    raw = request.headers.get("Last-Event-ID", "")
    resume_from = int(raw) + 1 if raw.isdigit() else 0

    conn_id = f"sse-{datetime.now().strftime('%H%M%S%f')}"
    return StreamingResponse(
        sse_event_stream(conn_id, resume_from),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


# ── WebSocket endpoint ────────────────────────────────────────────────────────
#
# Fix: use create_task instead of gather so we can explicitly cancel listen()
# when stream() finishes. With gather(), listen() blocks forever on
# receive_json() after the deployment is done — the coroutine leaks until
# the client closes the socket.

@app.websocket("/stream/ws")
async def stream_ws(websocket: WebSocket):
    await websocket.accept()
    conn_id = f"ws-{datetime.now().strftime('%H%M%S%f')}"
    manager.add_ws(conn_id, websocket)

    async def stream():
        async for _, entry in simulate_deployment():
            await websocket.send_json(entry)
        await websocket.send_json({"done": True})

    async def listen():
        while True:
            msg = await websocket.receive_json()
            if "ping" in msg:
                log.info("[WS]  ping from %s", conn_id)
                await websocket.send_json({"pong": msg["ping"]})

    stream_task = asyncio.create_task(stream())
    listen_task = asyncio.create_task(listen())
    try:
        await stream_task          # wait for deployment to finish
    except (WebSocketDisconnect, Exception):
        pass
    finally:
        listen_task.cancel()       # stop the blocking receive_json()
        with suppress(asyncio.CancelledError, Exception):
            await listen_task
        manager.remove_ws(conn_id)


# ── Static pages ──────────────────────────────────────────────────────────────

app.mount("/static", StaticFiles(directory="static"), name="static")


def _html(path: str) -> HTMLResponse:
    with open(f"static/{path}") as f:
        return HTMLResponse(f.read())


@app.get("/status")
async def status():
    return manager.counts

@app.get("/")
async def index():
    return _html("index.html")

@app.get("/sse")
async def sse_page():
    return _html("sse.html")

@app.get("/ws")
async def ws_page():
    return _html("ws.html")
