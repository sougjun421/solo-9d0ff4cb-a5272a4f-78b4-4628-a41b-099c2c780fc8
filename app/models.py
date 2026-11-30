"""ORM models: DEBUG sessions (quota) and shard log entries."""
from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import (
    BigInteger,
    DateTime,
    Index,
    Integer,
    String,
    Text,
    text,
)

# SQLite only autoincrements INTEGER PKs; on PostgreSQL use BIGINT.
BigIntPK = BigInteger().with_variant(Integer, "sqlite")
from sqlalchemy.orm import Mapped, mapped_column

from .database import Base


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class DebugSession(Base):
    """A temporary DEBUG window opened by the on-call engineer for one job.

    Only one ACTIVE session per job is allowed. ``quota_limit`` is the shared
    cap for every sample process writing that job. ``quota_used`` only moves
    forward inside the same transaction that successfully inserts a DEBUG row,
    guarded by a row lock (SELECT ... FOR UPDATE) so concurrent writers can
    never exceed the limit.
    """

    __tablename__ = "debug_sessions"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    job_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    status: Mapped[str] = mapped_column(String(16), nullable=False, index=True)
    # ACTIVE | REVOKED | EXPIRED
    quota_limit: Mapped[int] = mapped_column(Integer, nullable=False)
    quota_used: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow, onupdate=utcnow
    )
    revoke_reason: Mapped[str | None] = mapped_column(String(256), nullable=True)

    __table_args__ = (
        Index("ix_debug_sessions_job_status", "job_id", "status"),
        # Hard DB guarantee: at most one ACTIVE session per job, even if two
        # open requests race past the application-level check.
        Index(
            "ux_debug_sessions_one_active",
            "job_id",
            unique=True,
            sqlite_where=text("status = 'ACTIVE'"),
            postgresql_where=text("status = 'ACTIVE'"),
        ),
    )


class SegmentationLock(Base):
    """Per-(job, error_code) serialization key for ERROR segment maintenance.

    Ingestion of an ERROR carrying an error_code takes the row lock for its
    (job_id, error_code) key for the whole segment transaction, so concurrent
    writers decide "append / open / merge" in a total order and can never
    produce two segments for the same window or a corrupted merge.
    """

    __tablename__ = "segmentation_locks"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    job_id: Mapped[str] = mapped_column(String(128), nullable=False)
    error_code: Mapped[str] = mapped_column(String(64), nullable=False)

    __table_args__ = (
        Index(
            "ux_segmentation_locks_key",
            "job_id",
            "error_code",
            unique=True,
        ),
    )


class ErrorSegment(Base):
    """One incident segment: a run of same-code ERRORs of one job.

    Consecutive ERRORs (ordered by ``generated_at``) whose adjacent gap is at
    most :data:`SEGMENT_GAP_SECONDS` belong to the same segment. A late-arriving
    ERROR bridging two existing segments merges them: the surviving segment
    keeps its id (and may itself be redirected later), while the absorbed one
    gets ``merged_into`` set, so every old segment number still resolves to the
    whole merged segment.
    """

    __tablename__ = "error_segments"

    id: Mapped[int] = mapped_column(BigIntPK, primary_key=True, autoincrement=True)
    job_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    error_code: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True
    )
    ended_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True
    )
    # NULL while listed; set to the survivor segment id when absorbed by a
    # merge. Redirection may chain (A -> B -> C); lookups follow the chain.
    merged_into: Mapped[int | None] = mapped_column(BigIntPK, nullable=True)
    log_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow, onupdate=utcnow
    )

    __table_args__ = (
        Index("ix_error_segments_job_code", "job_id", "error_code"),
        Index(
            "ix_error_segments_job_started",
            "job_id",
            "error_code",
            "started_at",
        ),
    )


class ErrorSegmentShard(Base):
    """Distinct shards touched by a segment (denormalized for the list view).

    On merge the absorbed segment's rows are copied onto the survivor and the
    absorbed rows deleted, so listing a segment never touches ``log_entries``.
    """

    __tablename__ = "error_segment_shards"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    segment_id: Mapped[int] = mapped_column(BigIntPK, nullable=False)
    shard_id: Mapped[str] = mapped_column(String(64), nullable=False)

    __table_args__ = (
        Index(
            "ux_error_segment_shards_pair",
            "segment_id",
            "shard_id",
            unique=True,
        ),
    )


class LogEntry(Base):
    """One log line produced by a sample worker shard."""

    __tablename__ = "log_entries"

    id: Mapped[int] = mapped_column(BigIntPK, primary_key=True, autoincrement=True)
    job_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    shard_id: Mapped[str] = mapped_column(String(64), nullable=False)
    level: Mapped[str] = mapped_column(String(16), nullable=False, index=True)
    message: Mapped[str] = mapped_column(Text, nullable=False)
    # Optional error code, accepted only on ERROR lines. Same-code ERRORs of a
    # job are grouped into ErrorSegment incident windows.
    error_code: Mapped[str | None] = mapped_column(
        String(64), nullable=True, index=True
    )
    # Segment this line belongs to (ERROR with error_code only). Stays fixed on
    # merge: a segment query follows ErrorSegment.merged_into instead of
    # rewriting history rows.
    segment_id: Mapped[int | None] = mapped_column(
        BigIntPK, nullable=True, index=True
    )
    # When the sample process actually generated the line. Delayed delivery is
    # legal: a line may arrive long after generated_at.
    generated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True
    )
    # When the API accepted and stored it.
    stored_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )
    # Session that "paid" for this DEBUG line (quota provenance). NULL for INFO.
    session_id: Mapped[int | None] = mapped_column(
        Integer, nullable=True, index=True
    )

    __table_args__ = (
        Index("ix_log_entries_job_generated", "job_id", "generated_at"),
        Index("ix_log_entries_job_level", "job_id", "level"),
        Index("ix_log_entries_segment", "segment_id", "generated_at"),
    )


class SampleRun(Base):
    """Bookkeeping for a sample-run launched from the API."""

    __tablename__ = "sample_runs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    job_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    pid: Mapped[int | None] = mapped_column(Integer, nullable=True)
    status: Mapped[str] = mapped_column(String(16), nullable=False, index=True)
    # RUNNING | DONE | FAILED
    processes: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    lines_per_process: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    detail: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
