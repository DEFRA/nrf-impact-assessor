"""TraceIdMiddleware's log level for a failed request, and its response fields."""

import logging
from unittest.mock import patch

import pytest
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient

from app.common.auth import require_api_key
from app.common.log_utils import ExtraFieldsFilter
from app.common.tracing import TraceIdMiddleware
from app.config import config
from app.main import app as real_app

LOGGER = "app.common.tracing"


def _app_responding_with(status_code: int, level: object) -> FastAPI:
    app = FastAPI()
    app.add_middleware(TraceIdMiddleware)

    @app.get("/respond")
    async def respond(request: Request):
        request.state.error_log_level = level
        return JSONResponse({}, status_code=status_code)

    @app.get("/crash")
    async def crash():
        msg = "unhandled"
        raise RuntimeError(msg)

    return app


def _levels(caplog) -> list[int]:
    return [record.levelno for record in caplog.records if record.name == LOGGER]


class TestRequestedLevel:
    def test_a_route_can_raise_a_client_error_to_error(self, caplog):
        client = TestClient(_app_responding_with(400, "error"))
        with caplog.at_level(logging.INFO):
            client.get("/respond")

        assert _levels(caplog) == [logging.ERROR]

    def test_a_level_that_is_not_allowed_is_ignored_not_a_crash(self, caplog):
        client = TestClient(_app_responding_with(400, "err"))
        with caplog.at_level(logging.INFO):
            response = client.get("/respond")

        assert response.status_code == 400
        assert _levels(caplog) == [logging.WARNING]

    @pytest.mark.parametrize("level", ["debug", "info", "critical", None, 40])
    def test_only_warning_and_error_are_honoured(self, caplog, level):
        client = TestClient(_app_responding_with(400, level))
        with caplog.at_level(logging.DEBUG):
            client.get("/respond")

        assert _levels(caplog) == [logging.WARNING]

    def test_a_route_cannot_lower_a_server_error(self, caplog):
        client = TestClient(_app_responding_with(503, "warning"))
        with caplog.at_level(logging.INFO):
            client.get("/respond")

        assert _levels(caplog) == [logging.ERROR]


def _with_access_log(app):
    """Log a line as the response starts, where uvicorn writes its access line."""

    async def wrapped(scope, receive, send):
        async def logging_send(message):
            if message["type"] == "http.response.start":
                logging.getLogger("uvicorn.access").info("access")
            await send(message)

        await app(scope, receive, logging_send)

    return wrapped


@pytest.mark.parametrize(
    ("path", "status_code"), [("/respond", 200), ("/respond", 503), ("/crash", 500)]
)
def test_the_access_line_carries_the_status_and_response_time(
    caplog, monkeypatch, path, status_code
):
    ticks = iter([10.0, 11.5])
    monkeypatch.setattr("app.common.tracing.perf_counter", lambda: next(ticks))
    extra_fields = ExtraFieldsFilter()
    caplog.handler.addFilter(extra_fields)
    client = TestClient(
        _with_access_log(_app_responding_with(status_code, None)),
        raise_server_exceptions=False,
    )

    try:
        with caplog.at_level(logging.INFO):
            client.get(path)
    finally:
        caplog.handler.removeFilter(extra_fields)

    [line] = [r for r in caplog.records if r.name == "uvicorn.access"]
    assert line.http["response"] == {
        "status_code": status_code,
        "response_time": 1500,
    }


def test_an_unhandled_exception_is_re_raised_not_swallowed():
    """Swallowing it would lose the traceback from the logs."""
    client = TestClient(_app_responding_with(200, None))

    with pytest.raises(RuntimeError, match="unhandled"):
        client.get("/crash")


@pytest.fixture
def key_enforced():
    real_app.dependency_overrides.pop(require_api_key, None)
    with patch.object(config, "impact_assessor_api_key", "a-secret-key"):
        yield


@pytest.mark.parametrize("path", ["/check-boundary", "/compare-boundaries"])
def test_a_request_without_the_api_key_is_only_a_warning(key_enforced, caplog, path):
    """Scanners and misconfigured clients must not look like a service fault."""
    with caplog.at_level(logging.INFO):
        response = TestClient(real_app).post(path)

    assert response.status_code == 401
    assert _levels(caplog) == [logging.WARNING]
