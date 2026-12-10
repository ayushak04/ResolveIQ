"""New-intake provenance and scoped retry identity; no existing-row backfill."""
from alembic import op
import sqlalchemy as sa

revision = "0003_ticket_ingestion"
down_revision = "0002_durable_analysis"
branch_labels = depends_on = None


def upgrade():
    op.create_table(
        "ticket_ingestion",
        sa.Column("ticket_id", sa.String(20), sa.ForeignKey("tickets.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("source", sa.String(16), nullable=False),
        sa.Column("origin", sa.String(64), nullable=False, server_default="local"),
        sa.Column("external_id", sa.String(128)),
        sa.Column("idempotency_key", sa.String(128), nullable=False),
        sa.Column("payload_hash", sa.String(64), nullable=False),
        sa.Column("received_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("source", "origin", "idempotency_key", name="uq_ingestion_idempotency"),
        sa.UniqueConstraint("source", "origin", "external_id", name="uq_ingestion_external_id"),
        sa.CheckConstraint("source IN ('website','csv','api')", name="ingestion_source"),
        sa.CheckConstraint("origin ~ '[^[:space:]]'", name="ingestion_origin_nonblank"),
        sa.CheckConstraint("idempotency_key ~ '[^[:space:]]'", name="ingestion_key_nonblank"),
        sa.CheckConstraint("external_id IS NULL OR external_id ~ '[^[:space:]]'", name="ingestion_external_nonblank"),
        sa.CheckConstraint("payload_hash ~ '^[0-9a-f]{64}$'", name="ingestion_payload_hash"),
    )


def downgrade():
    # Discards retry/provenance metadata only; raw tickets and AI/state remain.
    op.drop_table("ticket_ingestion")
