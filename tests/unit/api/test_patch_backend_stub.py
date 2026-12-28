"""POST /test/patch-backend with no payload sends a stub the backend accepts."""

from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

from tests.unit.api.conftest import test_router_client as client

_BACKEND_URL = "http://backend:3001"


def test_stub_payload_carries_the_current_impact_request_time():
    backend_client = MagicMock(base_url=_BACKEND_URL)
    before = datetime.now(UTC)

    with (
        patch(
            "app.test.router.BackendConfig",
            return_value=MagicMock(base_url=_BACKEND_URL),
        ),
        patch("app.test.router.BackendClient", return_value=backend_client),
    ):
        response = client.post("/test/patch-backend", json={})

    assert response.status_code == 200
    reference, payload = backend_client.patch_quote.call_args.args
    assert reference == "NRL-000001"
    assert datetime.fromisoformat(payload["impactRequestedAt"]) >= before
