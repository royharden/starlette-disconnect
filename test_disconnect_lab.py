"""Checks for the in-process Starlette disconnect lab."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import disconnect_lab

ROOT = Path(__file__).resolve().parent
REPORT: dict | None = None


def report() -> dict:
    global REPORT
    if REPORT is None:
        import anyio

        REPORT = anyio.run(disconnect_lab.collect)
    return REPORT


def test_pinned_starlette_source_is_loaded() -> None:
    seen = report()
    assert seen["provenance"]["version"] == "1.10.0"
    assert seen["provenance"]["samefile"] is True
    assert seen["provenance"]["requests"] == "starlette/requests.py"
    assert seen["pin"]["ok"] is True
    assert seen["pin"]["head"] == disconnect_lab.PIN


def test_request_body_disconnect_raises_client_disconnect() -> None:
    assert report()["body_disconnect"] == "ClientDisconnect"


def test_complete_body_is_not_a_disconnect() -> None:
    seen = report()
    assert seen["body_complete"] == "synthetic-body"
    assert seen["still_connected"] is False


def test_queued_disconnect_is_visible_to_poll() -> None:
    assert report()["disconnect_polled"] is True


def test_base_http_middleware_forwards_disconnect() -> None:
    seen = report()["middleware_disconnect"]
    assert seen["downstream"] == "http.disconnect"
    assert seen["middleware_disconnected"] is True
    assert seen["status"] == 200


def test_streaming_response_stops_on_http_disconnect() -> None:
    seen = report()["stream_stop"]
    assert seen["stopped"] is True
    assert 4 <= seen["bytes"] < 400


def test_asgi_24_peer_reset_is_client_disconnect() -> None:
    seen = report()["stream_reset"]
    assert seen["raised"] == "ClientDisconnect"
    assert seen["saw_first"] is True


def test_exception_middleware_returns_http_exception() -> None:
    seen = report()["http_exception"]
    assert seen["status"] == 409
    assert seen["body"] == "synthetic-conflict"
    assert seen["error"] is None


def test_server_error_middleware_hides_detail_and_reraises() -> None:
    seen = report()["server_error"]
    assert seen["status"] == 500
    assert seen["body"] == "Internal Server Error"
    assert "synthetic-boom" not in seen["body"]
    assert seen["error"] == "RuntimeError"


def test_successful_route_stays_successful() -> None:
    seen = report()["steady"]
    assert seen["status"] == 200
    assert seen["body"] == "steady"
    assert seen["error"] is None


def test_inverted_disconnect_control_fails() -> None:
    completed = subprocess.run(
        [sys.executable, str(ROOT / "disconnect_lab.py"), "--inverted"],
        check=False,
        capture_output=True,
        text=True,
        cwd=str(ROOT),
    )
    assert completed.returncode == 1
    assert completed.stdout.strip() == "control-failed"
    assert completed.stderr == ""
