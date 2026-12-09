"""Add versioned operational knowledge and pgvector embedding cache."""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "20261208_0004"
down_revision = "20261207_0003"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("CREATE EXTENSION IF NOT EXISTS vector")
    op.create_table("knowledge_documents",
        sa.Column("document_id", sa.Uuid(), primary_key=True),
        sa.Column("document_type", sa.String(32), nullable=False),
        sa.Column("source_ref", sa.String(512), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("document_type", "source_ref", name="uq_knowledge_source"))
    op.create_index("ix_knowledge_documents_type", "knowledge_documents", ["document_type"])

    op.create_table("knowledge_document_versions",
        sa.Column("version_id", sa.Uuid(), primary_key=True),
        sa.Column("document_id", sa.Uuid(), sa.ForeignKey("knowledge_documents.document_id", ondelete="RESTRICT"), nullable=False),
        sa.Column("version_number", sa.Integer(), nullable=False),
        sa.Column("schema_version", sa.String(16), nullable=False),
        sa.Column("title", sa.String(240), nullable=False), sa.Column("body", sa.Text(), nullable=False),
        sa.Column("service_id", sa.String(63), sa.ForeignKey("services.service_id", ondelete="RESTRICT")),
        sa.Column("environment_id", sa.String(63)), sa.Column("incident_family", sa.String(40)),
        sa.Column("severity", sa.String(8)),
        sa.Column("tags_json", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("metadata_json", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("source_version", sa.String(128), nullable=False),
        sa.Column("content_hash", sa.String(64), nullable=False),
        sa.Column("source_created_at", sa.DateTime(timezone=True)),
        sa.Column("source_updated_at", sa.DateTime(timezone=True)),
        sa.Column("observed_at", sa.DateTime(timezone=True)),
        sa.Column("ingested_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("trust_level", sa.String(24), nullable=False),
        sa.Column("provenance_json", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("state", sa.String(16), nullable=False),
        sa.CheckConstraint("state IN ('active', 'superseded', 'deleted')", name="ck_knowledge_version_state"),
        sa.CheckConstraint("trust_level IN ('maintained', 'source_record', 'generated_metadata', 'derived_summary')", name="ck_knowledge_trust"),
        sa.UniqueConstraint("document_id", "content_hash", "schema_version", name="uq_knowledge_doc_hash"))
    op.create_index("ix_knowledge_versions_state", "knowledge_document_versions", ["state", "observed_at"])
    op.create_index("uq_knowledge_one_active_version", "knowledge_document_versions", ["document_id"],
        unique=True, postgresql_where=sa.text("state = 'active'"))

    op.create_table("knowledge_embedding_cache",
        sa.Column("model_version", sa.String(128), primary_key=True),
        sa.Column("text_hash", sa.String(64), primary_key=True),
        sa.Column("dimensions", sa.Integer(), nullable=False),
        sa.Column("embedding", pgvector_type(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint("dimensions = 384", name="ck_knowledge_embedding_dimensions"))

    op.create_table("knowledge_chunks",
        sa.Column("chunk_id", sa.Uuid(), primary_key=True),
        sa.Column("version_id", sa.Uuid(), sa.ForeignKey("knowledge_document_versions.version_id", ondelete="CASCADE"), nullable=False),
        sa.Column("chunker_version", sa.String(32), nullable=False), sa.Column("chunk_index", sa.Integer(), nullable=False),
        sa.Column("content", sa.Text(), nullable=False),
        sa.Column("section_path", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("content_hash", sa.String(64), nullable=False),
        sa.Column("embedding_model_version", sa.String(128)), sa.Column("embedding_text_hash", sa.String(64)),
        sa.Column("search_vector", postgresql.TSVECTOR()),
        sa.ForeignKeyConstraint(["embedding_model_version", "embedding_text_hash"],
            ["knowledge_embedding_cache.model_version", "knowledge_embedding_cache.text_hash"], ondelete="SET NULL"),
        sa.UniqueConstraint("version_id", "chunker_version", "chunk_index", name="uq_knowledge_chunk_order"))
    op.create_index("ix_knowledge_chunks_version", "knowledge_chunks", ["version_id", "chunker_version"])
    op.create_index("ix_knowledge_chunks_search_vector", "knowledge_chunks", ["search_vector"], postgresql_using="gin")

    op.create_table("knowledge_ingestion_runs",
        sa.Column("run_id", sa.Uuid(), primary_key=True), sa.Column("source_name", sa.String(32), nullable=False),
        sa.Column("status", sa.String(16), nullable=False), sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True)), sa.Column("documents_seen", sa.Integer(), nullable=False),
        sa.Column("documents_added", sa.Integer(), nullable=False), sa.Column("documents_updated", sa.Integer(), nullable=False),
        sa.Column("documents_unchanged", sa.Integer(), nullable=False), sa.Column("failed_count", sa.Integer(), nullable=False),
        sa.Column("manifest_sha256", sa.String(64), nullable=False), sa.Column("chunker_version", sa.String(32), nullable=False),
        sa.Column("embedding_model_version", sa.String(128), nullable=False))
    op.create_table("knowledge_ingestion_failures",
        sa.Column("failure_id", sa.Uuid(), primary_key=True),
        sa.Column("run_id", sa.Uuid(), sa.ForeignKey("knowledge_ingestion_runs.run_id", ondelete="CASCADE"), nullable=False),
        sa.Column("source_ref", sa.String(512), nullable=False), sa.Column("error_type", sa.String(128), nullable=False),
        sa.Column("error_message", sa.String(512), nullable=False), sa.Column("retryable", sa.Boolean(), nullable=False),
        sa.Column("occurred_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False))
    op.create_index("ix_knowledge_ingestion_failures_run_id", "knowledge_ingestion_failures", ["run_id"])


def pgvector_type():
    from pgvector.sqlalchemy import Vector
    return Vector(384)


def downgrade() -> None:
    op.drop_index("ix_knowledge_ingestion_failures_run_id", table_name="knowledge_ingestion_failures")
    op.drop_table("knowledge_ingestion_failures")
    op.drop_table("knowledge_ingestion_runs")
    op.drop_index("ix_knowledge_chunks_search_vector", table_name="knowledge_chunks")
    op.drop_index("ix_knowledge_chunks_version", table_name="knowledge_chunks")
    op.drop_table("knowledge_chunks")
    op.drop_table("knowledge_embedding_cache")
    op.drop_index("uq_knowledge_one_active_version", table_name="knowledge_document_versions")
    op.drop_index("ix_knowledge_versions_state", table_name="knowledge_document_versions")
    op.drop_table("knowledge_document_versions")
    op.drop_index("ix_knowledge_documents_type", table_name="knowledge_documents")
    op.drop_table("knowledge_documents")
