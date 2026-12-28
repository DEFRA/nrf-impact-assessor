"""TraceIdMiddleware's choice of level for a failed request."""

import logging
from unittest.mock import patch

import pytest
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient

from app.common.auth import require_api_key
from app.common.tracing import TraceIdMiddleware
from app.config import config
from app.main import app as real_app

LOGGER = "app.common.tracing"


def _app_failing_with(status_code: int, level: object) -> FastAPI:
    app = FastAPI()
    app.add_middleware(TraceIdMiddleware)

    @app.get("/fail")
    async def fail(request: Request):
        request.state.error_log_level = level
        return JSONResponse({}, status_code=status_code)

    return app


def _levels(caplog) -> list[int]:
    return [record.levelno for record in caplog.records if record.name == LOGGER]


class TestRequestedLevel:
    def test_a_route_can_raise_a_client_error_to_error(self, caplog):
        client = TestClient(_app_failing_with(400, "error"))
        with caplog.at_level(logging.INFO):
            client.get("/fail")

        assert _levels(caplog) == [logging.ERROR]

    def test_a_level_that_is_not_allowed_is_ignored_not_a_crash(self, caplog):
        client = TestClient(_app_failing_with(400, "err"))
        with caplog.at_level(logging.INFO):
            response = client.get("/fail")

        assert response.status_code == 400
        assert _levels(caplog) == [logging.WARNING]

    @pytest.mark.parametrize("level", ["debug", "info", "critical", None, 40])
    def test_only_warning_and_error_are_honoured(self, caplog, level):
        client = TestClient(_app_failing_with(400, level))
        with caplog.at_level(logging.DEBUG):
            client.get("/fail")

        assert _levels(caplog) == [logging.WARNING]

    def test_a_route_cannot_lower_a_server_error(self, caplog):
        client = TestClient(_app_failing_with(503, "warning"))
        with caplog.at_level(logging.INFO):
            client.get("/fail")

        assert _levels(caplog) == [logging.ERROR]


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
