"""Tests for the POST /levy/recalculate endpoint."""

import json
from datetime import UTC, date, datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from app.common.auth import API_KEY_HEADER, require_api_key
from app.config import config
from app.main import app
from app.repositories.levy import LevyPricingRows
from tests.conftest import (
    EDP_ID,
    EDP_NAME,
    NO_BASE_PRICE_DETAIL,
    UNKNOWN_EDP_DETAIL,
    UNKNOWN_EDP_ID,
)

URL = "/levy/recalculate"
VALID_BODY = {"edpId": 1, "units": 10, "requestDate": "2026-10-14T08:30:00Z"}


def _index(year: int, value: str = "400") -> SimpleNamespace:
    return SimpleNamespace(id=uuid4(), charging_year=year, cil_index=Decimal(value))


def _charge() -> SimpleNamespace:
    return SimpleNamespace(
        edp_id=1,
        edp_name=EDP_NAME,
        edp_start_date=date(2026, 1, 1),
        base_price_per_unit=Decimal("2675.0000"),
        base_price_effective_from=datetime(2026, 1, 1, tzinfo=UTC),
        original_base_price_per_unit=Decimal("2675.0000"),
    )


def _rows(charge: SimpleNamespace | None = None, *indices) -> LevyPricingRows:
    return LevyPricingRows(charge or _charge(), list(indices) or [_index(2026)])


@pytest.fixture
def client():
    return TestClient(app)


@pytest.fixture
def session(mocker):
    session = MagicMock()
    repository = MagicMock()
    repository.session.return_value.__enter__.return_value = session
    mocker.patch("app.levy.router._get_repository", return_value=repository)
    return session


@pytest.fixture
def db(mocker, session):
    return {
        "pricing": mocker.patch(
            "app.levy.service.get_levy_pricing_rows", return_value=_rows()
        ),
    }


def test_returns_the_levy_with_every_audit_field(client, db):
    response = client.post(URL, json=VALID_BODY)

    assert response.status_code == 200
    assert response.json() | {"calculationDate": None} == {
        "calculationDate": None,
        "provisionalAmount": 26750.0,
        "inflationAdjustedAmount": 26750.0,
        "originalBaseAmount": 26750.0,
        "baseChargePerUnit": 2675.0,
        "originalBaseChargePerUnit": 2675.0,
        "calculatorVersion": 1,
        "units": 10,
        "edpId": 1,
        "edpName": EDP_NAME,
    }


def test_returns_the_calculation_time_as_utc_iso_datetime(client, db):
    before = datetime.now(UTC)
    response = client.post(URL, json=VALID_BODY)
    after = datetime.now(UTC)

    calculation_date = response.json()["calculationDate"]
    assert calculation_date.endswith("Z")
    assert before <= datetime.fromisoformat(calculation_date) <= after


def test_prices_the_edp_at_the_requested_date_time(client, db):
    client.post(URL, json=VALID_BODY)

    assert db["pricing"].call_args.args[1:] == (
        1,
        datetime(2026, 10, 14, 8, 30, tzinfo=UTC),
    )


@pytest.mark.parametrize(
    "body",
    [
        {"units": 10, "requestDate": "2026-10-14T08:30:00Z"},
        VALID_BODY | {"edpId": None},
        VALID_BODY | {"edpId": ""},
    ],
)
def test_prices_edp_1_when_the_edp_is_empty(client, db, body):
    response = client.post(URL, json=body)

    assert response.status_code == 200
    assert db["pricing"].call_args.args[1] == 1


def test_does_not_write_to_the_database(client, db, session):
    client.post(URL, json=VALID_BODY)

    session.add.assert_not_called()
    session.commit.assert_not_called()


def test_inflates_the_levy_in_a_later_charging_year(client, db):
    db["pricing"].return_value = _rows(None, _index(2026), _index(2027, "420"))

    response = client.post(
        URL, json=VALID_BODY | {"requestDate": "2027-03-01T12:00:00Z"}
    )

    assert response.status_code == 200
    assert response.json()["provisionalAmount"] == 26750.0
    assert response.json()["inflationAdjustedAmount"] == 28087.5


def test_returns_not_found_when_no_base_price_is_in_force_for_the_edp(
    client, db, mocker
):
    db["pricing"].return_value = None
    mocker.patch("app.levy.router.get_edp", return_value=SimpleNamespace(id=EDP_ID))

    response = client.post(URL, json=VALID_BODY)

    assert response.status_code == 404
    assert response.json()["detail"] == NO_BASE_PRICE_DETAIL


def test_returns_not_found_when_the_edp_does_not_exist(client, db, mocker):
    db["pricing"].return_value = None
    mocker.patch("app.levy.router.get_edp", return_value=None)

    response = client.post(URL, json=VALID_BODY | {"edpId": UNKNOWN_EDP_ID})

    assert response.status_code == 404
    assert response.json()["detail"] == UNKNOWN_EDP_DETAIL


def test_prices_a_base_charge_with_pence(client, db):
    charge = _charge()
    charge.base_price_per_unit = Decimal("2675.55")
    db["pricing"].return_value = _rows(charge)

    response = client.post(URL, json=VALID_BODY)

    assert response.status_code == 200
    assert response.json()["provisionalAmount"] == 26755.5
    assert response.json()["inflationAdjustedAmount"] == 26755.5


def test_returns_unprocessable_when_the_levy_is_too_large(client, db):
    response = client.post(URL, json=VALID_BODY | {"units": 4_000_000})

    assert response.status_code == 422
    assert response.json()["detail"] == (
        "Levy of £10,700,000,000.00 for 4,000,000 units exceeds the maximum "
        "of £9,999,999,999.99. Reduce the number of units."
    )


def test_prices_the_most_units_under_the_maximum_levy(client, db):
    response = client.post(URL, json=VALID_BODY | {"units": 3_738_317})

    assert response.status_code == 200
    assert response.json()["provisionalAmount"] == 9_999_997_975.0
    assert response.json()["inflationAdjustedAmount"] == 9_999_997_975.0


def test_returns_unprocessable_for_the_first_units_over_the_maximum_levy(client, db):
    response = client.post(URL, json=VALID_BODY | {"units": 3_738_318})

    assert response.status_code == 422
    assert response.json()["detail"].startswith(
        "Levy of £10,000,000,650.00 for 3,738,318 units exceeds the maximum"
    )


@pytest.mark.parametrize("amount", ["9999999999.99", "9999999999.98", "9999999999.01"])
def test_amounts_near_the_maximum_keep_their_pence_as_json(client, db, amount):
    charge = _charge()
    charge.base_price_per_unit = Decimal(amount)
    charge.original_base_price_per_unit = Decimal(amount)
    db["pricing"].return_value = _rows(charge)

    response = client.post(URL, json=VALID_BODY | {"units": 1})

    assert response.status_code == 200
    body = json.loads(response.text, parse_float=Decimal)
    assert body["provisionalAmount"] == Decimal(amount)
    assert body["inflationAdjustedAmount"] == Decimal(amount)
    assert body["originalBaseAmount"] == Decimal(amount)


def test_returns_unprocessable_for_more_units_than_the_maximum(client, db):
    charge = _charge()
    charge.base_price_per_unit = Decimal("0.01")
    charge.original_base_price_per_unit = Decimal("0.01")
    db["pricing"].return_value = _rows(charge)

    response = client.post(URL, json=VALID_BODY | {"units": 2_147_483_648})

    assert response.status_code == 422
    assert response.json()["detail"] == (
        "2,147,483,648 units exceeds the maximum of 2,147,483,647. "
        "Reduce the number of units."
    )


def test_returns_unprocessable_for_more_units_than_decimal_precision(client, db):
    # 10**24 units x £2,675 has more digits than rounding to pence can hold.
    response = client.post(URL, json=VALID_BODY | {"units": 10**24})

    assert response.status_code == 422
    assert response.json()["detail"].startswith("Levy of £2,675,000,000,")


def test_returns_unprocessable_when_an_index_is_missing(client, db):
    db["pricing"].return_value = _rows(None, _index(2026))

    response = client.post(
        URL, json=VALID_BODY | {"requestDate": "2027-06-15T12:00:00Z"}
    )

    assert response.status_code == 422


@pytest.mark.parametrize(
    "body",
    [
        {},
        VALID_BODY | {"edpId": 0},
        VALID_BODY | {"edpId": -1},
        VALID_BODY | {"edpId": 1.0},
        VALID_BODY | {"edpId": 1.5},
        VALID_BODY | {"edpId": "one"},
        VALID_BODY | {"edpId": "2026-10-14T08:30:00Z"},
        VALID_BODY | {"edpId": True},
        VALID_BODY | {"units": None},
        VALID_BODY | {"units": 0},
        VALID_BODY | {"units": -1},
        VALID_BODY | {"units": "ten"},
        VALID_BODY | {"units": True},
        VALID_BODY | {"units": "10"},
        VALID_BODY | {"units": 10.0},
        VALID_BODY | {"edpId": "1"},
        VALID_BODY | {"requestDate": None},
        VALID_BODY | {"requestDate": "2026-02-30T08:30:00Z"},
        VALID_BODY | {"requestDate": 1791936000},
        {"edpId": 1, "requestDate": "2026-10-14T08:30:00Z"},
        VALID_BODY | {"requestDate": "14/10/2026"},
        VALID_BODY | {"requestDate": "2026-10-14"},
        VALID_BODY | {"requestDate": "2026-10-14T09:30:00"},
        VALID_BODY | {"requestDate": "2026-10-14T09:30:00+01:00"},
        VALID_BODY | {"requestDate": "2026-12-31T23:30:00-05:00"},
        {"edpId": 1, "units": 10},
        VALID_BODY | {"unexpected": True},
        VALID_BODY | {"nrfReference": "NRL-000001"},
        {"edp_id": 1, "units": 10, "request_date": "2026-10-14T09:30:00Z"},
        [VALID_BODY],
    ],
)
def test_returns_bad_request_for_an_invalid_body(client, db, body):
    response = client.post(URL, json=body)

    assert response.status_code == 400
    db["pricing"].assert_not_called()


@pytest.mark.parametrize(
    "content",
    [
        b"{not json",
        b"null",
        b'"2026-10-14T08:30:00Z"',
        b'{"units": "\xff"}',
        b'{"units": "\\ud800", "requestDate": "2026-10-14T09:30:00Z"}',
        b'{"units": 10, "requestDate": "\\ud800"}',
        b'{"units": 10, "requestDate": "2026-10-14T09:30:00Z", "\\ud800": 1}',
        b"",
    ],
)
def test_returns_bad_request_for_malformed_json(client, db, content):
    response = client.post(
        URL, content=content, headers={"content-type": "application/json"}
    )

    assert response.status_code == 400
    db["pricing"].assert_not_called()


@pytest.mark.parametrize(
    ("content", "key"),
    [
        (b'{"units": 3, "units": 4, "requestDate": "2026-10-14T08:30:00Z"}', "units"),
        (b'{"units": 3, "units": 3, "requestDate": "2026-10-14T08:30:00Z"}', "units"),
        (
            (
                b'{"edpId": 1, "edpId": 2, "units": 3,'
                b' "requestDate": "2026-10-14T08:30:00Z"}'
            ),
            "edpId",
        ),
    ],
)
def test_returns_bad_request_for_a_duplicate_key(client, db, content, key):
    response = client.post(
        URL, content=content, headers={"content-type": "application/json"}
    )

    assert response.status_code == 400
    assert response.json()["detail"] == [
        {"type": "duplicate_key", "loc": [key], "msg": f"Duplicate key '{key}'"}
    ]
    db["pricing"].assert_not_called()


@pytest.mark.parametrize(
    "headers",
    [
        {},
        {"content-type": "text/plain"},
        {"content-type": "application/x-www-form-urlencoded"},
        {"content-type": "application/json; charset=utf-8"},
    ],
)
def test_reads_the_body_as_json_whatever_the_content_type(client, db, headers):
    """The content-type is not checked: the body is always parsed as JSON."""
    response = client.post(URL, content=json.dumps(VALID_BODY), headers=headers)

    assert response.status_code == 200
    assert response.json()["provisionalAmount"] == 26750.0


@pytest.mark.parametrize("method", ["GET", "PUT"])
def test_rejects_other_methods(client, db, method):
    response = client.request(method, URL)

    assert response.status_code == 405
    db["pricing"].assert_not_called()


@pytest.mark.parametrize("api_key", [None, "wrong-key"])
def test_rejects_a_request_without_a_valid_api_key(client, db, mocker, api_key):
    app.dependency_overrides.pop(require_api_key, None)
    mocker.patch.object(config, "impact_assessor_api_key", "expected-key")
    headers = {API_KEY_HEADER: api_key} if api_key else {}

    response = client.post(URL, json=VALID_BODY, headers=headers)

    assert response.status_code == 401
    db["pricing"].assert_not_called()
