"""add edps.capacity

The housing units an EDP can commit to. The column is added nullable, EDP 1
(Norfolk) is backfilled with its committed capacity of 15,780 units, then it is
made NOT NULL, so an EDP added later must state its capacity.

Revision ID: 3b2cd5277a01
Revises: 9a4d7c2b1e30
Create Date: 2026-12-17 12:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "3b2cd5277a01"
down_revision: str | Sequence[str] | None = "9a4d7c2b1e30"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

TABLE = "edps"
COLUMN = "capacity"
CHECK = "ck_edps_capacity"
NORFOLK_EDP_ID = 1
NORFOLK_CAPACITY = 15780


def upgrade() -> None:
    op.add_column(
        TABLE, sa.Column(COLUMN, sa.Integer(), nullable=True), schema="public"
    )
    op.execute(
        sa.text(
            "UPDATE public.edps SET capacity = :capacity WHERE id = :id"
        ).bindparams(capacity=NORFOLK_CAPACITY, id=NORFOLK_EDP_ID)
    )
    op.alter_column(TABLE, COLUMN, nullable=False, schema="public")
    op.create_check_constraint(CHECK, TABLE, "capacity > 0", schema="public")


def downgrade() -> None:
    op.drop_constraint(CHECK, TABLE, schema="public", type_="check")
    op.drop_column(TABLE, COLUMN, schema="public")
