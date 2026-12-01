"""In-process ASGI client for pinned Starlette disconnect and middleware errors."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path
from typing import Any

import anyio

from starlette.applications import Starlette
from starlette.exceptions import HTTPException
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import ClientDisconnect, Request
from starlette.responses import PlainTextResponse, Response, StreamingResponse
from starlette.routing import Route
from starlette.types import ASGIApp, Message, Receive, Scope, Send

ROOT = Path(__file__).resolve().parent
UPSTREAM = Path(os.environ.get("STARLETTE_SOURCE", str(ROOT / "upstream"))).resolve()
PIN = "2745bbc5afa2f8ce900d290bedca2bc5d3f3cfe8"
MessageList = list[dict[str, Any]]


def http_scope(method: str, path: str, spec_version: str = "2.3") -> Scope:
    return {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": spec_version},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": b"",
        "headers": [(b"host", b"disconnect.lab")],
        "client": ("203.0.113.10", 0),
        "server": ("disconnect.lab", 80),
        "state": {},
    }


def once(messages: list[Message]) -> Receive:
    pending = list(messages)

    async def receive() -> Message:
        if not pending:
            await anyio.sleep_forever()
        return pending.pop(0)

    return receive


def provenance() -> dict[str, Any]:
    import starlette
    import starlette.requests as requests_mod

    loaded = Path(requests_mod.__file__).resolve()
    pinned = (UPSTREAM / "starlette" / "requests.py").resolve()
    digest = hashlib.sha256(loaded.read_bytes()).hexdigest()
    return {
        "version": starlette.__version__,
        "requests": pinned.relative_to(UPSTREAM).as_posix() if loaded == pinned else None,
        "samefile": loaded == pinned,
        "sha256": digest,
    }


def pin_status() -> dict[str, Any]:
    recorded = (ROOT / "PIN.txt").read_text(encoding="utf-8").strip()
    head = subprocess.run(
        ["git", "-C", str(UPSTREAM), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    changed = subprocess.run(
        ["git", "--no-optional-locks", "-C", str(UPSTREAM), "status", "--porcelain",
         "--untracked-files=all", "--", "starlette"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return {"recorded": recorded, "head": head, "ok": recorded == head == PIN and not changed}


async def body_disconnect_outcome() -> str:
    request = Request(http_scope("POST", "/body"), once([{"type": "http.disconnect"}]))
    try:
        await request.body()
    except ClientDisconnect:
        return "ClientDisconnect"
    return "no-disconnect"


async def _read_then_poll(messages: list[Message]) -> tuple[str, bool]:
    request = Request(http_scope("POST", "/body"), once(messages))
    body = (await request.body()).decode("ascii")
    return body, await request.is_disconnected()


def _finished_body(extra: Message | None = None) -> list[Message]:
    messages: list[Message] = [{"type": "http.request", "body": b"synthetic-body", "more_body": False}]
    if extra is not None:
        messages.append(extra)
    return messages


async def middleware_disconnect() -> dict[str, Any]:
    seen: dict[str, Any] = {}

    async def endpoint(scope: Scope, receive: Receive, send: Send) -> None:
        message = await receive()
        seen["downstream"] = message["type"]
        await Response(b"ack", status_code=200)(scope, receive, send)

    class WatchDisconnect(BaseHTTPMiddleware):
        async def dispatch(self, request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
            response = await call_next(request)
            seen["middleware_disconnected"] = await request.is_disconnected()
            return response

    sent: MessageList = []

    async def send(message: Message) -> None:
        sent.append(dict(message))

    await WatchDisconnect(endpoint)(http_scope("POST", "/watch"), once([{"type": "http.disconnect"}]), send)
    started = next(message for message in sent if message["type"] == "http.response.start")
    return {
        "downstream": seen.get("downstream"),
        "middleware_disconnected": seen.get("middleware_disconnected"),
        "status": started["status"],
    }


async def stream_stop() -> dict[str, Any]:
    streamed = 0
    disconnected = anyio.Event()

    async def receive() -> Message:
        await disconnected.wait()
        return {"type": "http.disconnect"}

    async def send(message: Message) -> None:
        nonlocal streamed
        if message["type"] == "http.response.body":
            streamed += len(message.get("body", b""))
            if streamed >= 4:
                disconnected.set()

    async def chunks() -> AsyncIterator[bytes]:
        while True:
            await anyio.sleep(0)
            yield b"abcd"

    with anyio.move_on_after(2) as cancel_scope:
        await StreamingResponse(chunks())(
            {"type": "http", "asgi": {"version": "3.0", "spec_version": "2.3"}},
            receive,
            send,
        )
    return {"stopped": not cancel_scope.cancel_called, "bytes": streamed}


async def stream_reset() -> dict[str, Any]:
    saw_first = False

    async def receive() -> Message:
        await anyio.sleep_forever()

    async def send(message: Message) -> None:
        nonlocal saw_first
        body = message.get("body", b"")
        if message["type"] == "http.response.body" and body:
            if saw_first:
                raise OSError("synthetic peer reset")
            saw_first = True

    async def chunks() -> AsyncIterator[bytes]:
        yield b"one"
        yield b"two"

    try:
        await StreamingResponse(chunks())(
            {"type": "http", "asgi": {"version": "3.0", "spec_version": "2.4"}},
            receive,
            send,
        )
    except ClientDisconnect:
        raised = "ClientDisconnect"
    else:
        raised = None
    return {"raised": raised, "saw_first": saw_first}


def make_app() -> Starlette:
    async def conflict(request: Request) -> Response:
        raise HTTPException(status_code=409, detail="synthetic-conflict")

    async def boom(request: Request) -> Response:
        raise RuntimeError("synthetic-boom")

    async def steady(request: Request) -> Response:
        return PlainTextResponse("steady", status_code=200)

    return Starlette(
        debug=False,
        routes=[
            Route("/conflict", conflict, methods=["GET"]),
            Route("/boom", boom, methods=["GET"]),
            Route("/steady", steady, methods=["GET"]),
        ],
    )


def _body_text(sent: MessageList) -> str:
    chunks = [message.get("body", b"") for message in sent if message["type"] == "http.response.body"]
    return b"".join(chunks).decode("utf-8")


async def drive_route(app: ASGIApp, path: str) -> dict[str, Any]:
    sent: MessageList = []

    async def send(message: Message) -> None:
        sent.append(dict(message))

    error: str | None = None
    try:
        await app(http_scope("GET", path), once([]), send)
    except Exception as exc:
        error = type(exc).__name__
    started = next(message for message in sent if message["type"] == "http.response.start")
    return {"status": started["status"], "body": _body_text(sent), "error": error}


async def collect() -> dict[str, Any]:
    app = make_app()
    with anyio.fail_after(15):
        return await _collect(app)


async def _collect(app: ASGIApp) -> dict[str, Any]:
    return {
        "provenance": provenance(),
        "pin": pin_status(),
        "body_disconnect": await body_disconnect_outcome(),
        "body_complete": (await _read_then_poll(_finished_body()))[0],
        "still_connected": (await _read_then_poll(_finished_body()))[1],
        "disconnect_polled": (await _read_then_poll(_finished_body({"type": "http.disconnect"})))[1],
        "middleware_disconnect": await middleware_disconnect(),
        "stream_stop": await stream_stop(),
        "stream_reset": await stream_reset(),
        "http_exception": await drive_route(app, "/conflict"),
        "server_error": await drive_route(app, "/boom"),
        "steady": await drive_route(app, "/steady"),
    }


def assess(report: dict[str, Any]) -> list[str]:
    middleware = report["middleware_disconnect"]
    stream = report["stream_stop"]
    reset = report["stream_reset"]
    server_error = report["server_error"]
    checks = {
        "version": report["provenance"]["version"] == "1.10.0",
        "samefile": report["provenance"]["samefile"] is True,
        "pin": report["pin"]["ok"] is True,
        "body_disconnect": report["body_disconnect"] == "ClientDisconnect",
        "body_complete": report["body_complete"] == "synthetic-body",
        "still_connected": report["still_connected"] is False,
        "disconnect_polled": report["disconnect_polled"] is True,
        "middleware_downstream": middleware["downstream"] == "http.disconnect",
        "middleware_flag": middleware["middleware_disconnected"] is True,
        "middleware_status": middleware["status"] == 200,
        "stream_stop": stream["stopped"] is True and 4 <= stream["bytes"] < 400,
        "stream_reset": reset["raised"] == "ClientDisconnect" and reset["saw_first"] is True,
        "http_exception": report["http_exception"] == {"status": 409, "body": "synthetic-conflict", "error": None},
        "server_error": server_error["status"] == 500
        and server_error["body"] == "Internal Server Error"
        and server_error["error"] == "RuntimeError"
        and "synthetic-boom" not in server_error["body"],
        "steady": report["steady"] == {"status": 200, "body": "steady", "error": None},
    }
    return [name for name, passed in checks.items() if not passed]


def run_inverted() -> int:
    # The real library raises ClientDisconnect. This claim is the opposite,
    # so a working pin exits 1. A broken pin that swallows disconnect exits 0.
    outcome = anyio.run(body_disconnect_outcome)
    if outcome == "ClientDisconnect":
        print("control-failed")
        return 1
    print("control-passed")
    return 0


def main(argv: list[str]) -> int:
    if "--inverted" in argv:
        return run_inverted()
    report = anyio.run(collect)
    failures = assess(report)
    print(json.dumps({"failures": failures, "report": report}, sort_keys=True))
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
