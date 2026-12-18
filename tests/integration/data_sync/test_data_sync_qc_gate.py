"""End-to-end proof that the QC gate (DM-1) rolls back a bad manifest."""

import contextlib
import gzip
import json
import os
from uuid import uuid4

import boto3
import pytest
from sqlalchemy import text

from app.config import AWSConfig
from app.data_sync.manifest import Manifest
from app.data_sync.qc_rules import load_qc_rules
from app.data_sync.service import run_data_sync
from tests.conftest import EDP_NAME
from tests.integration.data_sync.dumps import PG_DUMP_PREAMBLE

pytestmark = pytest.mark.integration

BUCKET = "nrf-ref-data-qc-test"

_ALL_TABLES = [
    "coefficient_layer",
    "edp_boundary_layer",
    "edp_edges",
    "edp_excluded_areas",
    "gcn_ponds",
    "gcn_risk_zones",
    "lookup_table",
    "lpa_boundaries",
    "nn_catchments",
    "subcatchments",
    "wwtw_catchments",
]

# The same 10m x 10m square in EPSG:27700, as EWKB hex, in each shape the QC
# rules can declare. Keyed by the names used in GeometryRule.expected_types.
_GOOD_GEOM_BY_TYPE = {
    "Polygon": (
        "0103000020346C0000"  # SRID 27700 Polygon
        "0100000005000000"  # 1 ring, 5 points
        "00000000000000000000000000000000"
        "00000000000000000000000000002440"
        "00000000000024400000000000002440"
        "00000000000024400000000000000000"
        "00000000000000000000000000000000"
    ),
    "MultiPolygon": (
        "0106000020346C000001000000"  # SRID 27700 MultiPolygon, 1 part
        "0103000000"  # part is a Polygon
        "0100000005000000"  # 1 ring, 5 points
        "00000000000000000000000000000000"
        "00000000000000000000000000002440"
        "00000000000024400000000000002440"
        "00000000000024400000000000000000"
        "00000000000000000000000000000000"
    ),
}

_QC_TABLE_RULES = load_qc_rules().tables

_SPATIAL_COLUMNS = "id, version, geometry, name, attributes, created_at"
_COEFFICIENT_COLUMNS = (
    "id, version, geometry, crome_id, lu_curr_n_coeff, lu_curr_p_coeff, "
    "n_resi_coeff, p_resi_coeff, created_at"
)


def _good_geom(table: str) -> str:
    """EWKB hex of a geometry type `table`'s QC rules accept.

    Derived from qc_rules.yaml rather than hardcoded: a dump built with the
    wrong shape silently trips the geometry_type rule, so pinning one literal
    type here would let a rule change quietly invalidate every fixture below.
    Tables with no geometry rule are not shape-checked; Polygon serves.
    """
    rules = _QC_TABLE_RULES.get(table)
    if rules is None or rules.geometry is None:
        return _GOOD_GEOM_BY_TYPE["Polygon"]
    return _GOOD_GEOM_BY_TYPE[rules.geometry.expected_types[0]]


def _dump(table: str, columns: str, rows: list[str]) -> bytes:
    body = (
        PG_DUMP_PREAMBLE
        + f"COPY public.{table} ({columns}) FROM stdin;\n"
        + "".join(rows)
        + "\\.\n"
    )
    return gzip.compress(body.encode())


def _spatial_dump(table: str, name: str, attributes: str) -> bytes:
    """One-row dump for a table on the shared spatial-layer column set."""
    return _dump(
        table,
        _SPATIAL_COLUMNS,
        [
            (
                f"{uuid4()}\t1\t{_good_geom(table)}\t{name}\t{attributes}"
                "\t2026-01-01 00:00:00+00\n"
            )
        ],
    )


def _good_dumps() -> dict[str, bytes]:
    """Minimal one-row, QC-passing dump for every allow-listed table."""
    dumps = {}
    attrs_by_table = {
        "wwtw_catchments": '{"WwTw_ID": 1}',
        "nn_catchments": '{"OID": 1, "N2K_Site_N": "Site A"}',
        "subcatchments": '{"OPCAT_NAME": "Catchment A"}',
        "edp_boundary_layer": json.dumps({"EDP_Name": EDP_NAME, "EDP_Id": 1}),
        "lpa_boundaries": '{"NAME": "Authority A"}',
        "gcn_risk_zones": '{"RZ": "Green"}',
        "gcn_ponds": "{}",
        "edp_edges": "{}",
        "edp_excluded_areas": '{"site_name": "Yare Broads and Marshes SSSI"}',
    }
    for table, attrs in attrs_by_table.items():
        dumps[table] = _spatial_dump(table, "Name", attrs)
    dumps["coefficient_layer"] = _dump(
        "coefficient_layer",
        _COEFFICIENT_COLUMNS,
        [
            (
                f"{uuid4()}\t1\t{_good_geom('coefficient_layer')}\tCROME1"
                "\t10\t0.5\t12\t1.2\t2026-01-01 00:00:00+00\n"
            )
        ],
    )
    dumps["lookup_table"] = _dump(
        "lookup_table",
        "id, name, version, data, schema, description, source, license, created_at",
        [
            (
                f"{uuid4()}\twwtw_lookup\t1\t"
                '[{"wwtw_code": "1", "wwtw_subcatchment": "Catchment A"}]'
                "\t\\N\t\\N\t\\N\t\\N\t2026-01-01 00:00:00+00\n"
            ),
            (
                f"{uuid4()}\trates_lookup\t1\t"
                '[{"nn_catchment": "Site A", "occupancy_rate": 2.4}]'
                "\t\\N\t\\N\t\\N\t\\N\t2026-01-01 00:00:00+00\n"
            ),
        ],
    )
    return dumps


def _reset_sync_state(engine) -> None:
    """Return the sync bookkeeping tables to their empty, pre-run state.

    A run that reaches promotion also writes data_active_version, which other
    data_sync tests insert into assuming it is empty — so a successful run has
    more to undo than a rolled-back one.
    """
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM public.data_load_history"))
        conn.execute(text("DELETE FROM public.data_rollback_event"))
        conn.execute(text("DELETE FROM public.data_sync_run"))
        conn.execute(text("DELETE FROM public.data_active_version"))
        for table in _ALL_TABLES:
            conn.execute(text(f"TRUNCATE public.{table} CASCADE"))


def _publish(s3_client, dumps: dict[str, bytes], version: str) -> Manifest:
    """Upload every dump under `version` and return the manifest pointing at them."""
    tables_map = {}
    for table, body in dumps.items():
        key = f"public_{table}_{version}.sql.gz"
        s3_client.put_object(Bucket=BUCKET, Key=f"dumps/{key}", Body=body)
        tables_map[table] = {"key": key, "version": version}
    return Manifest(tables=tables_map)


def _start_run(engine):
    """Insert a running data_sync_run row and return its id."""
    run_id = uuid4()
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO public.data_sync_run (id, status) VALUES (:id, 'running')"
            ),
            {"id": str(run_id)},
        )
    return run_id


def _run_row(conn, run_id):
    return conn.execute(
        text("SELECT status, error FROM public.data_sync_run WHERE id = :id"),
        {"id": str(run_id)},
    ).one()


def _table_counts(conn) -> dict[str, int]:
    return {
        table: conn.execute(
            text(f"SELECT count(*) FROM public.{table}")  # noqa: S608
        ).scalar()
        for table in _ALL_TABLES
    }


@pytest.fixture
def data_sync_env(monkeypatch):
    """Point the sync at the test database and the localstack bucket."""
    monkeypatch.setenv("DB_IAM_AUTHENTICATION", "false")
    monkeypatch.setenv("DB_DATABASE", "test_nrf_impact")
    monkeypatch.setenv("DATA_SYNC_S3_BUCKET", BUCKET)
    monkeypatch.setenv("DATA_SYNC_S3_PREFIX", "dumps")
    monkeypatch.setenv(
        "AWS_ENDPOINT_URL", os.environ.get("AWS_ENDPOINT_URL", "http://localhost:4566")
    )


@pytest.fixture
def s3_localstack():
    endpoint = os.environ.get("AWS_ENDPOINT_URL", "http://localhost:4566")
    region = AWSConfig().region
    client = boto3.client("s3", region_name=region, endpoint_url=endpoint)
    with contextlib.suppress(client.exceptions.BucketAlreadyOwnedByYou):
        client.create_bucket(
            Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": region}
        )
    return client


def test_bad_manifest_rolls_back_every_table_and_records_per_table_detail(
    test_engine, s3_localstack, data_sync_env
):
    dumps = _good_dumps()
    # Break nn_catchments: row-count floor will be satisfied (first load, no
    # previous version) but its business key is NULL -> rule 3 fails.
    dumps["nn_catchments"] = _spatial_dump("nn_catchments", "Bad", "\\N")
    # Break coefficient_layer: coefficient out of range.
    dumps["coefficient_layer"] = _dump(
        "coefficient_layer",
        _COEFFICIENT_COLUMNS,
        [
            (
                f"{uuid4()}\t1\t{_good_geom('coefficient_layer')}\tCROME1"
                "\t9999\t0.5\t12\t1.2\t2026-01-01 00:00:00+00\n"
            )
        ],
    )

    manifest = _publish(s3_localstack, dumps, "20260701_120000")

    _reset_sync_state(test_engine)
    run_id = _start_run(test_engine)

    run_data_sync(run_id, manifest, force=False)

    with test_engine.connect() as conn:
        run_row = _run_row(conn, run_id)
        counts = _table_counts(conn)
        history = conn.execute(
            text(
                "SELECT table_name, status, status_detail FROM public.data_load_history "
                "WHERE run_id = :id"
            ),
            {"id": str(run_id)},
        ).all()

    assert run_row.status == "failed"
    assert "nn_catchments" in run_row.error
    assert "coefficient_layer" in run_row.error
    assert all(count == 0 for count in counts.values())  # nothing promoted

    history_by_table = {row.table_name: row for row in history}
    assert set(history_by_table) == set(_ALL_TABLES)
    assert history_by_table["nn_catchments"].status == "failed"
    assert "key_not_null" in history_by_table["nn_catchments"].status_detail
    assert history_by_table["coefficient_layer"].status == "failed"
    assert "coefficient_range" in history_by_table["coefficient_layer"].status_detail
    # A clean table caught in the same rolled-back batch gets the generic detail.
    assert history_by_table["wwtw_catchments"].status == "failed"
    assert "blocked by QC failure" in history_by_table["wwtw_catchments"].status_detail

    _reset_sync_state(test_engine)


def test_good_manifest_passes_qc_and_promotes_every_table(
    test_engine, s3_localstack, data_sync_env
):
    """The counterpart to the rollback test: _good_dumps must actually pass.

    Without this, a dump that violates a rule for every table still satisfies
    the rollback test above (it only asserts the run failed), so the fixtures
    can drift out of agreement with qc_rules.yaml unnoticed.
    """
    manifest = _publish(s3_localstack, _good_dumps(), "20260701_130000")

    _reset_sync_state(test_engine)
    run_id = _start_run(test_engine)

    run_data_sync(run_id, manifest, force=True)

    with test_engine.connect() as conn:
        run_row = _run_row(conn, run_id)
        counts = _table_counts(conn)
        history = conn.execute(
            text(
                "SELECT table_name, status FROM public.data_load_history "
                "WHERE run_id = :id"
            ),
            {"id": str(run_id)},
        ).all()

    assert run_row.status == "success", run_row.error
    assert run_row.error is None
    # Every table promoted its row(s); lookup_table carries two.
    assert counts["lookup_table"] == 2
    assert all(counts[t] == 1 for t in _ALL_TABLES if t != "lookup_table"), counts
    assert {row.table_name for row in history} == set(_ALL_TABLES)
    assert all(row.status == "success" for row in history)

    _reset_sync_state(test_engine)


def _insert_row(conn, table: str, columns: str, values: str) -> None:
    conn.execute(text(f"INSERT INTO public.{table} ({columns}) VALUES ({values})"))  # noqa: S608


def test_subset_qc_referential_uses_active_version_not_retained_inactive(
    test_engine, s3_localstack, data_sync_env
):
    """A subset sync's referential QC must read an unstaged referenced table at
    its *active* version. A key that exists only in a superseded (inactive)
    retained version must NOT satisfy the check — otherwise a subset load could
    pass by matching stale rows.

    Setup (seeded directly to isolate the version-pinning behaviour from the
    referential web of a full sync): wwtw_catchments has WwTw_ID 1 and
    nn_catchments has "Site A" active; the subcatchment "OLD" exists only in
    subcatchments version 1, which is retained but inactive (active pointer is
    version 2, carrying "NEW"). A subset sync of lookup_table whose wwtw_lookup
    references subcatchment "OLD" must fail QC.
    """
    _reset_sync_state(test_engine)
    geom = _good_geom("subcatchments")
    with test_engine.begin() as conn:
        # wwtw_catchments / nn_catchments: one active row each carrying the
        # referenced WwTw_ID 1 and "Site A".
        _insert_row(
            conn,
            "wwtw_catchments",
            "id, version, geometry, name, attributes, created_at",
            f"gen_random_uuid(), 1, '{geom}', 'W', '{{\"WwTw_ID\": 1}}', now()",
        )
        _insert_row(
            conn,
            "nn_catchments",
            "id, version, geometry, name, attributes, created_at",
            f"gen_random_uuid(), 1, '{geom}', 'N', "
            '\'{"OID": 1, "N2K_Site_N": "Site A"}\', now()',
        )
        # subcatchments: version 1 carries "OLD" (will be inactive), version 2
        # carries "NEW" and is the active version.
        _insert_row(
            conn,
            "subcatchments",
            "id, version, geometry, name, attributes, created_at",
            f"gen_random_uuid(), 1, '{geom}', 'S', "
            '\'{"OPCAT_NAME": "OLD"}\', now()',
        )
        _insert_row(
            conn,
            "subcatchments",
            "id, version, geometry, name, attributes, created_at",
            f"gen_random_uuid(), 2, '{geom}', 'S', "
            '\'{"OPCAT_NAME": "NEW"}\', now()',
        )
        conn.execute(
            text(
                "INSERT INTO public.data_active_version "
                "(table_name, active_version) VALUES "
                "('wwtw_catchments', 1), ('nn_catchments', 1), "
                "('subcatchments', 2)"
            )
        )

    # wwtw_lookup references WwTw_ID 1 (active) and subcatchment "OLD" (only in
    # the inactive subcatchments version 1); rates_lookup references "Site A".
    body = _dump(
        "lookup_table",
        "id, name, version, data, schema, description, source, license, created_at",
        [
            (
                f"{uuid4()}\twwtw_lookup\t1\t"
                '[{"wwtw_code": "1", "wwtw_subcatchment": "OLD"}]'
                "\t\\N\t\\N\t\\N\t\\N\t2026-01-01 00:00:00+00\n"
            ),
            (
                f"{uuid4()}\trates_lookup\t1\t"
                '[{"nn_catchment": "Site A", "occupancy_rate": 2.4}]'
                "\t\\N\t\\N\t\\N\t\\N\t2026-01-01 00:00:00+00\n"
            ),
        ],
    )
    manifest = _publish(s3_localstack, {"lookup_table": body}, "20260701_160000")
    run_id = _start_run(test_engine)

    run_data_sync(run_id, manifest, force=False)

    with test_engine.connect() as conn:
        run_row = _run_row(conn, run_id)
        lookup_count = conn.execute(
            text("SELECT count(*) FROM public.lookup_table")
        ).scalar()

    # Active subcatchments (version 2) has only "NEW", so "OLD" is unmatched and
    # the referential check fails — the subset load rolls back.
    assert run_row.status == "failed"
    assert "referential_wwtw_lookup_subcatchment" in (run_row.error or "")
    assert "referential_wwtw_lookup_wwtw_code" not in (run_row.error or "")
    assert "referential_rates_lookup_nn_catchment" not in (run_row.error or "")
    assert lookup_count == 0

    _reset_sync_state(test_engine)


def test_row_count_floor_uses_active_version_not_rolled_back_max(
    test_engine, s3_localstack, data_sync_env, monkeypatch
):
    """After a rollback, the row-count floor must be measured against the
    *active* version, not MAX(version).

    Setup mirrors the aftermath of a real rollback: gcn_ponds version 1 (the
    good load) holds 10 rows and is the active version; version 2 (the bad load
    that was rolled back away from) holds 1 row and is retained but inactive.
    MAX(version) is therefore 2.

    A reload of 2 rows is 20% of the active version's 10 — below the 90% floor,
    so it must FAIL. Measured against the inactive MAX instead it would be 200%
    of 1 row and sail through, which is the bug: rolling back away from a bad
    small load would leave the gate anchored to that bad load.
    """
    monkeypatch.setenv("DATA_SYNC_TABLES", '["gcn_ponds"]')

    _reset_sync_state(test_engine)
    geom = _good_geom("gcn_ponds")
    with test_engine.begin() as conn:
        for i in range(10):  # version 1: the good, active load
            _insert_row(
                conn,
                "gcn_ponds",
                "id, version, geometry, name, attributes, created_at",
                f"gen_random_uuid(), 1, '{geom}', 'P{i}', '{{}}', now()",
            )
        # version 2: the bad load that was rolled back away from — retained but
        # inactive, and MAX(version).
        _insert_row(
            conn,
            "gcn_ponds",
            "id, version, geometry, name, attributes, created_at",
            f"gen_random_uuid(), 2, '{geom}', 'PBAD', '{{}}', now()",
        )
        conn.execute(
            text(
                "INSERT INTO public.data_active_version "
                "(table_name, active_version) VALUES ('gcn_ponds', 1)"
            )
        )

    body = _dump(
        "gcn_ponds",
        _SPATIAL_COLUMNS,
        [
            (
                f"{uuid4()}\t1\t{_good_geom('gcn_ponds')}\tNEW1\t{{}}"
                "\t2026-01-01 00:00:00+00\n"
            ),
            (
                f"{uuid4()}\t1\t{_good_geom('gcn_ponds')}\tNEW2\t{{}}"
                "\t2026-01-01 00:00:00+00\n"
            ),
        ],
    )
    manifest = _publish(s3_localstack, {"gcn_ponds": body}, "20260728_090000")
    run_id = _start_run(test_engine)

    run_data_sync(run_id, manifest, force=False)

    with test_engine.connect() as conn:
        run_row = _run_row(conn, run_id)
        active = conn.execute(
            text(
                "SELECT active_version FROM public.data_active_version "
                "WHERE table_name = 'gcn_ponds'"
            )
        ).scalar()

    assert run_row.status == "failed"
    assert "rule=row_count" in (run_row.error or "")
    # The floor names the active version's 10 rows, not the inactive MAX's 1.
    assert "of previous 10" in (run_row.error or "")
    assert active == 1  # nothing promoted

    _reset_sync_state(test_engine)


@pytest.mark.parametrize(
    ("table", "case", "version", "name", "attributes", "expected_rule"),
    [
        # Empty attributes object -> attributes.site_name is NULL. The
        # check-boundary exclusion gate reads the site-name list, so an unnamed
        # exclusion polygon would be invisible to it and the boundary would
        # wrongly stay on the EDP route instead of being sent to HRA.
        (
            "edp_excluded_areas",
            "null_site_name",
            "20260701_140000",
            "Unnamed",
            "{}",
            "non_null",
        ),
        # site_name present but `name` is whitespace. attributes.site_name being
        # present does not imply the `name` column is usable, and the exclusion
        # gate reads `name`. A blank one passes an IS NULL rule, so it needs the
        # stricter non_blank check.
        (
            "edp_excluded_areas",
            "blank_name_column",
            "20260701_150000",
            "   ",
            '{"site_name": "Blank Name SSSI"}',
            "non_blank",
        ),
        # The LPA lookup fails for a boundary overlapping an LPA it cannot
        # name, and it reads `name`, not attributes.NAME.
        (
            "lpa_boundaries",
            "blank_lpa_name_column",
            "20260701_160000",
            "   ",
            '{"NAME": "Authority A"}',
            "non_blank",
        ),
    ],
)
def test_unusable_name_fails_qc(
    test_engine,
    s3_localstack,
    data_sync_env,
    table,
    case,
    version,
    name,
    attributes,
    expected_rule,
):
    """A polygon the boundary checks could not name must fail QC, not load."""
    dumps = _good_dumps()
    dumps[table] = _spatial_dump(table, name, attributes)

    manifest = _publish(s3_localstack, dumps, version)

    _reset_sync_state(test_engine)
    run_id = _start_run(test_engine)

    run_data_sync(run_id, manifest, force=True)

    with test_engine.connect() as conn:
        run_row = _run_row(conn, run_id)
        detail = conn.execute(
            text(
                "SELECT status, status_detail FROM public.data_load_history "
                "WHERE run_id = :id AND table_name = :table"
            ),
            {"id": str(run_id), "table": table},
        ).one()
        count = conn.execute(
            text(f"SELECT count(*) FROM public.{table}")  # noqa: S608 - table is a test parameter
        ).scalar()

    assert run_row.status == "failed"
    assert table in run_row.error
    assert detail.status == "failed"
    assert expected_rule in detail.status_detail
    assert count == 0, "a QC failure must leave the table empty"

    _reset_sync_state(test_engine)


def test_edp_boundary_without_edp_id_fails_qc(
    test_engine, s3_localstack, data_sync_env
):
    """An EDP polygon with no EDP_Id must fail QC: the levy cannot price it."""
    dumps = _good_dumps()
    dumps["edp_boundary_layer"] = _spatial_dump(
        "edp_boundary_layer", "Name", json.dumps({"EDP_Name": EDP_NAME})
    )

    manifest = _publish(s3_localstack, dumps, "20260701_170000")

    _reset_sync_state(test_engine)
    run_id = _start_run(test_engine)

    run_data_sync(run_id, manifest, force=True)

    with test_engine.connect() as conn:
        run_row = _run_row(conn, run_id)
        detail = conn.execute(
            text(
                "SELECT status, status_detail FROM public.data_load_history "
                "WHERE run_id = :id AND table_name = 'edp_boundary_layer'"
            ),
            {"id": str(run_id)},
        ).one()

    assert run_row.status == "failed"
    assert detail.status == "failed"
    assert "attributes.EDP_Id" in detail.status_detail

    _reset_sync_state(test_engine)


@pytest.mark.parametrize("edp_id", [1.0, 0, "", "abc", True])
def test_edp_boundary_with_an_invalid_edp_id_fails_qc(
    test_engine, s3_localstack, data_sync_env, edp_id
):
    """An EDP_Id the boundary check cannot read must fail QC, or every boundary
    overlapping that polygon would fail with a 500."""
    dumps = _good_dumps()
    dumps["edp_boundary_layer"] = _spatial_dump(
        "edp_boundary_layer",
        "Name",
        json.dumps({"EDP_Name": EDP_NAME, "EDP_Id": edp_id}),
    )

    manifest = _publish(s3_localstack, dumps, "20260701_180000")

    _reset_sync_state(test_engine)
    run_id = _start_run(test_engine)

    run_data_sync(run_id, manifest, force=True)

    with test_engine.connect() as conn:
        run_row = _run_row(conn, run_id)
        detail = conn.execute(
            text(
                "SELECT status, status_detail FROM public.data_load_history "
                "WHERE run_id = :id AND table_name = 'edp_boundary_layer'"
            ),
            {"id": str(run_id)},
        ).one()

    assert run_row.status == "failed"
    assert detail.status == "failed"
    assert "rule=positive_integer" in detail.status_detail

    _reset_sync_state(test_engine)
