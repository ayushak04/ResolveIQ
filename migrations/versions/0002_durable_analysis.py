"""Compact current analysis and fenced processing state; no LLM/cache imports."""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "0002_durable_analysis"
down_revision = "0001_existing_tickets"
branch_labels = depends_on = None


def upgrade():
    op.create_table(
        "ticket_analyses",
        sa.Column("ticket_id", sa.String(20), sa.ForeignKey("tickets.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("priority", sa.String(8), nullable=False),
        sa.Column("category", sa.String(20), nullable=False),
        sa.Column("sentiment", sa.String(8), nullable=False),
        sa.Column("summary", sa.String(500), nullable=False),
        sa.Column("tags", postgresql.ARRAY(sa.String(64)), nullable=False),
        sa.Column("model_identifier", sa.String(120), nullable=False),
        sa.Column("input_hash", sa.String(64), nullable=False),
        sa.Column("pipeline_version", sa.String(64), nullable=False),
        sa.Column("analysis_token", sa.Uuid(), nullable=False),
        sa.Column("analyzed_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint("priority IN ('low','medium','high','critical')", name="analysis_priority"),
        sa.CheckConstraint("category IN ('billing','technical','feature_request','complaint','general')", name="analysis_category"),
        sa.CheckConstraint("sentiment IN ('positive','neutral','negative','angry')", name="analysis_sentiment"),
        sa.CheckConstraint("length(summary) BETWEEN 1 AND 500", name="analysis_summary"),
        sa.CheckConstraint("cardinality(tags) <= 5 AND array_position(tags, NULL) IS NULL AND array_position(tags, '') IS NULL", name="analysis_tags"),
    )
    op.create_table(
        "ticket_processing",
        sa.Column("ticket_id", sa.String(20), sa.ForeignKey("tickets.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("status", sa.String(16), nullable=False, server_default="pending"),
        sa.Column("attempt_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("started_at", sa.DateTime(timezone=True)),
        sa.Column("finished_at", sa.DateTime(timezone=True)),
        sa.Column("claim_token", sa.Uuid()),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True)),
        sa.Column("last_error_code", sa.String(64)),
        sa.CheckConstraint("status IN ('pending','processing','completed','failed')", name="processing_status"),
        sa.CheckConstraint("attempt_count >= 0", name="processing_attempts"),
        sa.CheckConstraint("(status = 'processing' AND claim_token IS NOT NULL AND lease_expires_at IS NOT NULL) OR (status <> 'processing' AND claim_token IS NULL AND lease_expires_at IS NULL)", name="processing_claim"),
    )
    op.execute("INSERT INTO ticket_processing (ticket_id) SELECT id FROM tickets")


def downgrade():
    # Removes only the new derived analysis/state tables, never raw requests.
    op.drop_table("ticket_processing")
    op.drop_table("ticket_analyses")
