# Deployment Log Streaming

A side-by-side prototype comparing two approaches to real-time log delivery using FastAPI.

| | SSE | WebSocket |
|---|---|---|
| Protocol | HTTP/1.1 keep-alive | Upgraded TCP (`101`) |
| Direction | Server → Client | Bidirectional |
| Auto-reconnect | Yes (browser built-in) | Manual |
| Resume on reconnect | Yes (`Last-Event-ID`) | No |
| Best for | Log tailing, feeds, dashboards | Chat, games, collaborative editing |

## Setup

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Run

```bash
uvicorn server:app --reload
```

Then open http://localhost:8000

## Pages

| URL | Description |
|---|---|
| `/` | Overview + comparison table |
| `/sse` | SSE demo — streams logs, auto-resumes after server restart |
| `/ws` | WebSocket demo — streams logs + bidirectional ping |
| `/status` | Live connection count (JSON) |

## API Endpoints

| Method | Path | Description |
|---|---|---|
| `GET` | `/stream/sse` | SSE stream (`text/event-stream`) |
| `WS` | `/stream/ws` | WebSocket stream |

Each connection starts a fresh simulated deployment (~40 log lines, ~45s end-to-end).

## Key implementation details

### SSE — `Last-Event-ID` resume

Each event is sent with an `id:` field (the step index):

```
id: 12
data: {"timestamp": "...", "level": "info", "message": "..."}

```

The browser stores the last received id internally on the `MessageEvent` (`evt.lastEventId`). On reconnect it automatically sends `Last-Event-ID: 12` as a request header. The server reads it and resumes from step 13 — no server-side session storage needed.

To demo: start a deployment on `/sse`, kill the server mid-stream, restart it — logs resume from where they stopped.

### WebSocket — task lifecycle

Streaming and client message handling run as separate `asyncio` tasks:

```python
stream_task = asyncio.create_task(stream())   # sends log lines
listen_task = asyncio.create_task(listen())   # receives pings

await stream_task          # wait for deployment to finish
listen_task.cancel()       # explicitly tear down the listener
```

Using `asyncio.gather()` instead would leave `listen()` blocked on `receive_json()` indefinitely after streaming completes — a coroutine leak until the client closes the socket.

### Connection registry

A `ConnectionManager` class tracks all live connections in memory. In production this moves to Redis pub/sub so all horizontally-scaled server instances share state and can fan out messages to clients on any instance.

## Known gaps (intentional for a prototype)

- No auth on stream endpoints
- No real CI/CD hook — deployment steps are hardcoded
- WebSocket client has no reconnection logic (SSE auto-reconnects, WS doesn't)
- No failure scenario in the simulation — deployments always succeed
- `Last-Event-ID` resume only works within a server process restart; a cold start with different random delays means timing differs, not log content
