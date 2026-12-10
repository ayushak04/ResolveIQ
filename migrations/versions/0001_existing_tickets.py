"""Adopt the existing raw-ticket table without altering or deleting its records."""
from alembic import op, context
import sqlalchemy as sa

revision = "0001_existing_tickets"
down_revision = None
branch_labels = depends_on = None


def upgrade():
    op.create_table(
        "tickets",
        sa.Column("id", sa.String(20), primary_key=True),
        sa.Column("subject", sa.String(500), nullable=False),
        sa.Column("body", sa.Text(), nullable=False),
        sa.Column("from_name", sa.String(200), nullable=False),
        sa.Column("from_email", sa.String(300), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        if_not_exists=True,
    )
    if not context.is_offline_mode():
        inspector = sa.inspect(op.get_bind())
        columns = inspector.get_columns("tickets")
        expected = {"id": (sa.String, 20), "subject": (sa.String, 500), "body": (sa.Text, None),
                    "from_name": (sa.String, 200), "from_email": (sa.String, 300), "created_at": (sa.DateTime, None)}
        valid = {c["name"] for c in columns} == set(expected)
        for c in columns:
            typ, length = expected.get(c["name"], (type(None), None))
            valid = valid and isinstance(c["type"], typ) and not c["nullable"]
            if length is not None:
                valid = valid and c["type"].length == length
            if c["name"] == "created_at":
                valid = valid and c["type"].timezone
        if not valid or inspector.get_pk_constraint("tickets")["constrained_columns"] != ["id"]:
            raise RuntimeError("Existing tickets schema differs from the verified baseline; migration stopped")


def downgrade():
    # This adoption revision never drops raw tickets, even when reverting to base.
    pass
