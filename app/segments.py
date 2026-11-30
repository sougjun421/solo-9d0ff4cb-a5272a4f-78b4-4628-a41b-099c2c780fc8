"""Incident segmentation for same-code ERROR logs.

Rules (per job_id + error_code):

* ERROR lines are ordered by their *generation* time (``generated_at``); a
  line may arrive late, out of arrival order.
* Two neighbouring lines belong to the same segment while the gap between
  them is at most :data:`SEGMENT_GAP_SECONDS` (30 s).
* A late-arriving ERROR that bridges two existing segments merges them. The
  surviving segment keeps its id; the absorbed segment gets ``merged_into``
  pointing at the survivor, so both old segment numbers still resolve to the
  whole merged segment. The list endpoint only shows the surviving segment.
* All segment bookkeeping runs in the SAME transaction as the log insert,
  serialized per (job, code) by a key lock. A failed write rolls back
  everything, leaving the previous segments and logs untouched.

Segment lookups are index-only: a segment's logs are fetched through
``segment_id`` (plus the ids absorbed into it), never by scanning the job's
whole log table.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from sqlalchemy import select, text
from sqlalchemy.orm import Session

from .models import ErrorSegment, ErrorSegmentShard, LogEntry

SEGMENT_GAP_SECONDS = 30


def _as_utc(dt: datetime) -> datetime:
    """SQLite drops tzinfo on storage; treat naive values as UTC."""
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


# ---------------------------------------------------------------------------
# Per-(job, error_code) serialization
# ---------------------------------------------------------------------------

def _is_sqlite(session: Session) -> bool:
    return session.bind.dialect.name == "sqlite"


def acquire_segment_lock(session: Session, job_id: str, error_code: str) -> None:
    """Take the writer key lock for one (job, error_code).

    The lock row is created on first use (``ON CONFLICT DO NOTHING`` works on
    both SQLite >= 3.24 and PostgreSQL). On PostgreSQL it is then locked
    ``FOR UPDATE`` so concurrent ingesters of the same key serialize. On
    SQLite the write transaction already holds the database write lock
    (``BEGIN IMMEDIATE``), so a plain SELECT is enough.
    """
    session.execute(
        text(
            "INSERT INTO segmentation_locks (job_id, error_code) "
            "VALUES (:job_id, :code) ON CONFLICT DO NOTHING"
        ),
        {"job_id": job_id, "code": error_code},
    )
    if not _is_sqlite(session):
        session.execute(
            text(
                "SELECT id FROM segmentation_locks "
                "WHERE job_id = :job_id AND error_code = :code FOR UPDATE"
            ),
            {"job_id": job_id, "code": error_code},
        )


# ---------------------------------------------------------------------------
# Segment maintenance (caller must hold the key lock and run in one txn)
# ---------------------------------------------------------------------------

def _active_segments(session: Session, job_id: str, error_code: str):
    return list(
        session.scalars(
            select(ErrorSegment).where(
                ErrorSegment.job_id == job_id,
                ErrorSegment.error_code == error_code,
                ErrorSegment.merged_into.is_(None),
            )
        ).all()
    )


def _upsert_shard(session: Session, segment_id: int, shard_id: str) -> None:
    session.execute(
        text(
            "INSERT INTO error_segment_shards (segment_id, shard_id) "
            "VALUES (:sid, :shard) ON CONFLICT DO NOTHING"
        ),
        {"sid": segment_id, "shard": shard_id},
    )


def assign_segment(
    session: Session,
    job_id: str,
    error_code: str,
    shard_id: str,
    generated_at: datetime,
) -> ErrorSegment:
    """Place one ERROR line into its segment, creating/merging as needed.

    Must be called inside the ingestion transaction while holding
    :func:`acquire_segment_lock` for the same key.
    """
    gap = timedelta(seconds=SEGMENT_GAP_SECONDS)
    gen = _as_utc(generated_at)
    segments = _active_segments(session, job_id, error_code)

    # 1) Timestamp inside an existing span: simply join it (no split).
    target = next(
        (
            s
            for s in segments
            if _as_utc(s.started_at) <= gen <= _as_utc(s.ended_at)
        ),
        None,
    )
    if target is None:
        predecessor = max(
            (s for s in segments if _as_utc(s.ended_at) < gen),
            key=lambda s: _as_utc(s.ended_at),
            default=None,
        )
        successor = min(
            (s for s in segments if _as_utc(s.started_at) > gen),
            key=lambda s: _as_utc(s.started_at),
            default=None,
        )
        links_prev = (
            predecessor is not None
            and (gen - _as_utc(predecessor.ended_at)) <= gap
        )
        links_next = (
            successor is not None
            and (_as_utc(successor.started_at) - gen) <= gap
        )

        if links_prev and links_next:
            # 2) Late line bridges two segments: absorb successor into
            #    predecessor. Only ONE merged segment remains visible.
            target = predecessor
            target.ended_at = successor.ended_at
            target.log_count += successor.log_count
            successor.merged_into = target.id
            session.flush()
            # Keep redirection chains depth-1: everything that pointed at the
            # absorbed segment now points at the survivor.
            for old in session.scalars(
                select(ErrorSegment).where(
                    ErrorSegment.merged_into == successor.id
                )
            ).all():
                old.merged_into = target.id
            # Carry the absorbed segment's shard set over.
            for row in session.scalars(
                select(ErrorSegmentShard).where(
                    ErrorSegmentShard.segment_id == successor.id
                )
            ).all():
                _upsert_shard(session, target.id, row.shard_id)
            session.query(ErrorSegmentShard).filter(
                ErrorSegmentShard.segment_id == successor.id
            ).delete(synchronize_session=False)
        elif links_prev:
            target = predecessor
            target.ended_at = generated_at
        elif links_next:
            target = successor
            target.started_at = generated_at
        else:
            # 3) Isolated line: a brand-new incident segment.
            target = ErrorSegment(
                job_id=job_id,
                error_code=error_code,
                started_at=generated_at,
                ended_at=generated_at,
                log_count=0,
            )
            session.add(target)
            session.flush()

    target.log_count += 1
    _upsert_shard(session, target.id, shard_id)
    session.flush()
    return target


# ---------------------------------------------------------------------------
# Reads
# ---------------------------------------------------------------------------

def resolve_segment(session: Session, segment_id: int) -> ErrorSegment | None:
    """Follow ``merged_into`` to the live segment.

    Merges keep every pointer depth-1 by construction (see
    :func:`assign_segment`); the loop is defensive only.
    """
    seg = session.get(ErrorSegment, segment_id)
    seen: set[int] = set()
    while seg is not None and seg.merged_into is not None and seg.id not in seen:
        seen.add(seg.id)
        seg = session.get(ErrorSegment, seg.merged_into)
    return seg


def _member_segment_ids(session: Session, canonical: ErrorSegment) -> list[int]:
    """All segment ids whose lines now belong to the canonical segment."""
    absorbed = session.scalars(
        select(ErrorSegment.id).where(ErrorSegment.merged_into == canonical.id)
    ).all()
    return [canonical.id, *absorbed]


def list_segments(
    session: Session,
    job_id: str,
    error_code: str | None = None,
    limit: int = 200,
    offset: int = 0,
) -> list[ErrorSegment]:
    """List live (non-absorbed) segments for a job, newest start first."""
    stmt = select(ErrorSegment).where(
        ErrorSegment.job_id == job_id,
        ErrorSegment.merged_into.is_(None),
    )
    if error_code:
        stmt = stmt.where(ErrorSegment.error_code == error_code)
    stmt = stmt.order_by(ErrorSegment.started_at.desc(), ErrorSegment.id.desc())
    stmt = stmt.limit(min(max(limit, 1), 1000)).offset(max(offset, 0))
    return list(session.scalars(stmt).all())


def segment_shards(session: Session, segment_id: int) -> list[str]:
    rows = session.scalars(
        select(ErrorSegmentShard.shard_id)
        .where(ErrorSegmentShard.segment_id == segment_id)
        .order_by(ErrorSegmentShard.shard_id.asc())
    ).all()
    return list(rows)


def merged_from_ids(session: Session, canonical_id: int) -> list[int]:
    return list(
        session.scalars(
            select(ErrorSegment.id)
            .where(ErrorSegment.merged_into == canonical_id)
            .order_by(ErrorSegment.id.asc())
        ).all()
    )


def segment_member_ids(session: Session, canonical: ErrorSegment) -> list[int]:
    return _member_segment_ids(session, canonical)


def fetch_segment_logs(
    session: Session,
    canonical: ErrorSegment,
    limit: int = 500,
    offset: int = 0,
) -> list[LogEntry]:
    """Return the segment's logs via segment_id indexes only.

    The job's whole log table is never scanned: the query filters on the
    canonical segment id plus the ids it absorbed (each stored row keeps the
    id it was originally assigned).
    """
    member_ids = _member_segment_ids(session, canonical)
    stmt = (
        select(LogEntry)
        .where(LogEntry.segment_id.in_(member_ids))
        .order_by(LogEntry.generated_at.asc(), LogEntry.id.asc())
        .limit(min(max(limit, 1), 1000))
        .offset(max(offset, 0))
    )
    return list(session.scalars(stmt).all())
