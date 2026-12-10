"""Owned CSV operations and atomic row receipts; no old-table edits/backfill."""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "0004_csv_import_foundation"
down_revision = "0003_ticket_ingestion"
branch_labels = depends_on = None


def upgrade():
    op.create_table(
        "csv_imports",
        sa.Column("id", sa.String(32), primary_key=True),
        sa.Column("origin", sa.String(64), nullable=False),
        sa.Column("operation_key", sa.String(128), nullable=False),
        sa.Column("content_fingerprint", sa.String(64), nullable=False),
        sa.Column("filename", sa.String(255), nullable=False),
        sa.Column("status", sa.String(24), nullable=False, server_default="registered"),
        sa.Column("total_rows", sa.Integer()),
        sa.Column("claim_token", sa.Uuid()),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True)),
        sa.Column("last_error_code", sa.String(32)),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("origin", "operation_key", name="uq_csv_import_operation"),
        sa.CheckConstraint("id ~ '^[0-9a-f]{32}$'", name="csv_import_id"),
        sa.CheckConstraint("origin ~ '[^[:space:]]'", name="csv_import_origin"),
        sa.CheckConstraint("operation_key ~ '^[!-~]{1,128}$'", name="csv_import_operation"),
        sa.CheckConstraint("content_fingerprint ~ '^[0-9a-f]{64}$'", name="csv_import_fingerprint"),
        sa.CheckConstraint("length(filename) BETWEEN 1 AND 255", name="csv_import_filename"),
        sa.CheckConstraint("status IN ('registered','processing','completed','completed_with_errors','failed')", name="csv_import_status"),
        sa.CheckConstraint("total_rows IS NULL OR total_rows >= 0", name="csv_import_total"),
        sa.CheckConstraint("(status = 'processing' AND claim_token IS NOT NULL AND lease_expires_at IS NOT NULL) OR (status <> 'processing' AND claim_token IS NULL AND lease_expires_at IS NULL)", name="csv_import_claim"),
        sa.CheckConstraint("status NOT IN ('completed','completed_with_errors') OR total_rows IS NOT NULL", name="csv_import_completion"),
        sa.CheckConstraint("last_error_code IS NULL OR last_error_code IN ('invalid_row','missing_required','invalid_value','external_id_conflict','storage_failed','interrupted')", name="csv_import_error"),
    )
    op.create_table(
        "csv_import_rows",
        sa.Column("import_id", sa.String(32), sa.ForeignKey("csv_imports.id", ondelete="RESTRICT"), primary_key=True),
        sa.Column("row_number", sa.Integer(), primary_key=True),
        sa.Column("row_fingerprint", sa.String(64), nullable=False),
        sa.Column("outcome", sa.String(8), nullable=False),
        sa.Column("ticket_id", sa.String(20), sa.ForeignKey("ticket_ingestion.ticket_id", ondelete="RESTRICT")),
        sa.Column("error_code", sa.String(32)),
        sa.Column("error_fields", postgresql.ARRAY(sa.String(32)), nullable=False, server_default="{}"),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("ticket_id", name="uq_csv_import_row_ticket"),
        sa.CheckConstraint("row_number >= 1", name="csv_row_number"),
        sa.CheckConstraint("row_fingerprint ~ '^[0-9a-f]{64}$'", name="csv_row_fingerprint"),
        sa.CheckConstraint("outcome IN ('accepted','rejected','failed')", name="csv_row_outcome"),
        sa.CheckConstraint("(outcome = 'accepted' AND ticket_id IS NOT NULL AND error_code IS NULL AND cardinality(error_fields) = 0) OR (outcome IN ('rejected','failed') AND ticket_id IS NULL AND error_code IS NOT NULL)", name="csv_row_receipt"),
        sa.CheckConstraint("error_code IS NULL OR error_code IN ('invalid_row','missing_required','invalid_value','external_id_conflict','storage_failed','interrupted')", name="csv_row_error"),
        sa.CheckConstraint("cardinality(error_fields) <= 6 AND array_position(error_fields, NULL) IS NULL AND error_fields <@ ARRAY['subject','body','from_name','from_email','occurred_at','external_id']::varchar[]", name="csv_row_error_fields"),
    )


def downgrade():
    # Explicit rollback loses import history/receipts, never tickets/AI/state.
    # Do not run against real imports without a reviewed recovery plan.
    op.drop_table("csv_import_rows")
    op.drop_table("csv_imports")
