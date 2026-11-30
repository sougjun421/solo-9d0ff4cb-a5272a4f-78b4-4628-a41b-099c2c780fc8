"""FastAPI entrypoint.

Run locally:  uvicorn app.main:app --host 0.0.0.0 --port 8000
Interactive docs (start/stop DEBUG, trigger samples, query logs): /docs
"""
from __future__ import annotations

import os
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException, Query
from sqlalchemy.orm import Session

from . import services
from . import segments as seg_service
from .database import get_sessionmaker, init_db
from .models import DebugSession, ErrorSegment, LogEntry, SampleRun
from .schemas import (
    DebugOpenRequest,
    DebugSessionOut,
    ErrorSegmentOut,
    ErrorSegmentListResponse,
    IngestResultItem,
    LogEntryOut,
    LogIngestRequest,
    LogIngestResponse,
    LogQueryResponse,
    SampleRunOut,
    SampleRunRequest,
    SegmentDetailResponse,
    SegmentLogsResponse,
)
from .runner import list_runs, spawn_sample_run


def get_db():
    SessionLocal = get_sessionmaker()
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    yield


app = FastAPI(
    title="Transcode Shard DEBUG Quota Service",
    version="1.0.0",
    description=(
        "On-call tool: temporarily enable DEBUG logging for a transcoding job "
        "with a deadline and a shared line cap. Two local sample processes "
        "write shard-tagged logs against the same quota."
    ),
    lifespan=lifespan,
)


def _session_out(ds: DebugSession) -> DebugSessionOut:
    return DebugSessionOut(
        id=ds.id,
        job_id=ds.job_id,
        status=ds.status,
        quota_limit=ds.quota_limit,
        quota_used=ds.quota_used,
        quota_remaining=max(0, ds.quota_limit - ds.quota_used),
        expires_at=ds.expires_at,
        created_at=ds.created_at,
        updated_at=ds.updated_at,
        revoke_reason=ds.revoke_reason,
    )


# ---------------------------------------------------------------------------
# Health
# ---------------------------------------------------------------------------
@app.get("/health", tags=["meta"])
def health():
    return {"status": "ok"}


# ---------------------------------------------------------------------------
# DEBUG session management
# ---------------------------------------------------------------------------
@app.post(
    "/api/v1/debug/sessions",
    response_model=DebugSessionOut,
    status_code=201,
    tags=["debug-sessions"],
    summary="Open a temporary DEBUG window for a job",
)
def open_debug(req: DebugOpenRequest, db: Session = Depends(get_db)):
    try:
        ds = services.open_debug(
            db,
            job_id=req.job_id,
            quota_limit=req.quota_limit,
            expires_at=req.expires_at,
            ttl_seconds=req.ttl_seconds,
        )
    except services.ServiceError as e:
        raise HTTPException(status_code=e.status_code, detail=e.detail) from e
    return _session_out(ds)


@app.post(
    "/api/v1/debug/sessions/{job_id}/revoke",
    response_model=DebugSessionOut,
    tags=["debug-sessions"],
    summary="Revoke the ACTIVE DEBUG window (queued DEBUG becomes void)",
)
def revoke_debug(
    job_id: str,
    reason: str = Query(default=None, description="optional revoke reason"),
    db: Session = Depends(get_db),
):
    try:
        ds = services.revoke_debug(db, job_id, reason)
    except services.ServiceError as e:
        raise HTTPException(status_code=e.status_code, detail=e.detail) from e
    return _session_out(ds)


@app.get(
    "/api/v1/debug/sessions",
    response_model=list[DebugSessionOut],
    tags=["debug-sessions"],
    summary="List DEBUG sessions (optionally filter by job)",
)
def get_sessions(job_id: str | None = None, db: Session = Depends(get_db)):
    return [_session_out(s) for s in services.list_sessions(db, job_id)]


@app.get(
    "/api/v1/debug/sessions/{job_id}/active",
    response_model=DebugSessionOut,
    tags=["debug-sessions"],
    summary="Get the currently ACTIVE session for a job, if any",
)
def get_active(job_id: str, db: Session = Depends(get_db)):
    ds = services.get_active_session(db, job_id)
    if ds is None:
        raise HTTPException(404, f"no ACTIVE debug session for job {job_id!r}")
    return _session_out(ds)


# ---------------------------------------------------------------------------
# Log ingestion (sample processes call this)
# ---------------------------------------------------------------------------
@app.post(
    "/api/v1/logs",
    response_model=LogIngestResponse,
    tags=["logs"],
    summary="Ingest shard log lines (DEBUG is quota-checked and row-locked)",
)
def ingest_logs(req: LogIngestRequest, db: Session = Depends(get_db)):
    results: list[IngestResultItem] = []
    accepted = rejected = 0
    for item in req.logs:
        ok, reason, sid, segment_id = services.ingest_one(
            db,
            job_id=item.job_id,
            shard_id=item.shard_id,
            level=item.level,
            message=item.message,
            generated_at=item.generated_at,
            error_code=item.error_code,
        )
        results.append(
            IngestResultItem(
                accepted=ok,
                level=item.level,
                reason=reason,
                session_id=sid,
                segment_id=segment_id,
            )
        )
        accepted += int(ok)
        rejected += int(not ok)
    return LogIngestResponse(
        received=len(req.logs),
        accepted=accepted,
        rejected=rejected,
        results=results,
    )


# ---------------------------------------------------------------------------
# Log queries
# ---------------------------------------------------------------------------
@app.get(
    "/api/v1/logs/{job_id}",
    response_model=LogQueryResponse,
    tags=["logs"],
    summary="Query stored logs; DEBUG auto-filtered when no active session",
)
def query_logs(
    job_id: str,
    include_debug: bool | None = Query(
        default=None,
        description="Override auto behavior. Default: true only while ACTIVE.",
    ),
    level: str | None = Query(default=None, pattern="^(DEBUG|INFO|WARNING|ERROR)$"),
    error_code: str | None = Query(
        default=None, description="Filter by the ERROR error_code."
    ),
    limit: int = Query(default=200, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db),
):
    code = error_code.strip().upper() if error_code else None
    rows, debug_active, effective = services.query_logs(
        db,
        job_id,
        include_debug=include_debug,
        level=level,
        limit=limit,
        offset=offset,
        error_code=code,
    )
    return LogQueryResponse(
        job_id=job_id,
        debug_active=debug_active,
        include_debug=effective,
        total=len(rows),
        items=[LogEntryOut.model_validate(r) for r in rows],
    )


# ---------------------------------------------------------------------------
# ERROR incident segments
# ---------------------------------------------------------------------------
def _segment_out(db: Session, seg) -> ErrorSegmentOut:
    return ErrorSegmentOut(
        id=seg.id,
        job_id=seg.job_id,
        error_code=seg.error_code,
        started_at=seg.started_at,
        ended_at=seg.ended_at,
        log_count=seg.log_count,
        shards=seg_service.segment_shards(db, seg.id),
        merged_from=seg_service.merged_from_ids(db, seg.id),
    )


@app.get(
    "/api/v1/error-segments/{job_id}",
    response_model=ErrorSegmentListResponse,
    tags=["error-segments"],
    summary="List a job's live incident segments (merged segments show once)",
)
def list_error_segments(
    job_id: str,
    error_code: str | None = Query(
        default=None, description="Optional filter on the ERROR error_code."
    ),
    limit: int = Query(default=200, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db),
):
    code = error_code.strip().upper() if error_code else None
    rows = seg_service.list_segments(db, job_id, code, limit=limit, offset=offset)
    return ErrorSegmentListResponse(
        job_id=job_id,
        total=len(rows),
        items=[_segment_out(db, s) for s in rows],
    )


@app.get(
    "/api/v1/error-segments/detail/{segment_id}",
    response_model=SegmentDetailResponse,
    tags=["error-segments"],
    summary="Get one segment; old ids absorbed by a merge redirect to the whole",
)
def get_error_segment(segment_id: int, db: Session = Depends(get_db)):
    original = db.get(ErrorSegment, segment_id)
    if original is None:
        raise HTTPException(404, f"segment {segment_id} not found")
    canonical = seg_service.resolve_segment(db, segment_id)
    return SegmentDetailResponse(
        segment_id=segment_id,
        canonical_segment_id=canonical.id,
        job_id=canonical.job_id,
        error_code=canonical.error_code,
        started_at=canonical.started_at,
        ended_at=canonical.ended_at,
        log_count=canonical.log_count,
        shards=seg_service.segment_shards(db, canonical.id),
        merged_from=seg_service.merged_from_ids(db, canonical.id),
        was_merged=canonical.id != segment_id,
    )


@app.get(
    "/api/v1/error-segments/detail/{segment_id}/logs",
    response_model=SegmentLogsResponse,
    tags=["error-segments"],
    summary="Fetch the logs of one segment by segment number (index-only)",
)
def get_error_segment_logs(
    segment_id: int,
    limit: int = Query(default=500, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db),
):
    original = db.get(ErrorSegment, segment_id)
    if original is None:
        raise HTTPException(404, f"segment {segment_id} not found")
    canonical = seg_service.resolve_segment(db, segment_id)
    rows = seg_service.fetch_segment_logs(db, canonical, limit=limit, offset=offset)
    return SegmentLogsResponse(
        segment_id=segment_id,
        canonical_segment_id=canonical.id,
        job_id=canonical.job_id,
        error_code=canonical.error_code,
        total=len(rows),
        items=[LogEntryOut.model_validate(r) for r in rows],
    )


# ---------------------------------------------------------------------------
# Sample process orchestration
# ---------------------------------------------------------------------------
@app.post(
    "/api/v1/sample-runs",
    response_model=SampleRunOut,
    status_code=201,
    tags=["sample-runs"],
    summary="Spawn local sample shard processes writing one job's logs",
)
def start_sample_run(req: SampleRunRequest, db: Session = Depends(get_db)):
    base_url = os.getenv("SAMPLE_BASE_URL", "http://127.0.0.1:8000")
    run = spawn_sample_run(
        db,
        job_id=req.job_id.strip(),
        processes=req.processes,
        lines_per_process=req.lines_per_process,
        debug_ratio=req.debug_ratio,
        max_delay_seconds=req.max_delay_seconds,
        seed=req.seed,
        base_url=base_url,
        error_ratio=req.error_ratio,
        error_code=req.error_code,
    )
    return SampleRunOut.model_validate(run)


@app.get(
    "/api/v1/sample-runs",
    response_model=list[SampleRunOut],
    tags=["sample-runs"],
    summary="List sample runs",
)
def get_sample_runs(job_id: str | None = None, db: Session = Depends(get_db)):
    return [SampleRunOut.model_validate(r) for r in list_runs(db, job_id)]
