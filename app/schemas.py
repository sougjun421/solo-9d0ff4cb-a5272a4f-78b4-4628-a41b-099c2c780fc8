"""Pydantic request/response schemas."""
from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field, field_validator, model_validator


class DebugOpenRequest(BaseModel):
    job_id: str = Field(..., min_length=1, max_length=128, examples=["job-1001"])
    quota_limit: int = Field(..., gt=0, le=1_000_000, examples=[20])
    # Either an absolute ISO-8601 deadline or a relative TTL in seconds.
    expires_at: datetime | None = Field(
        default=None, description="Absolute deadline (ISO-8601, UTC recommended)."
    )
    ttl_seconds: int | None = Field(
        default=None, gt=0, le=7 * 24 * 3600, description="Relative TTL in seconds."
    )

    @field_validator("job_id")
    @classmethod
    def _strip(cls, v: str) -> str:
        v = v.strip()
        if not v:
            raise ValueError("job_id must not be blank")
        return v


class DebugSessionOut(BaseModel):
    id: int
    job_id: str
    status: str
    quota_limit: int
    quota_used: int
    quota_remaining: int
    expires_at: datetime
    created_at: datetime
    updated_at: datetime
    revoke_reason: str | None = None

    model_config = {"from_attributes": True}


class LogIngestItem(BaseModel):
    job_id: str = Field(..., min_length=1, max_length=128)
    shard_id: str = Field(..., min_length=1, max_length=64)
    level: str = Field(..., pattern="^(DEBUG|INFO|WARNING|ERROR)$")
    message: str = Field(..., min_length=1, max_length=8192)
    # Optional: when the line was produced. Defaults to server time on arrival.
    # A past timestamp models delayed delivery of an already-produced line.
    generated_at: datetime | None = None
    # Optional error code, valid only for ERROR lines. Same-code ERRORs of a
    # job are grouped into 30s-gap incident segments.
    error_code: str | None = Field(
        default=None,
        min_length=1,
        max_length=64,
        pattern=r"^[A-Za-z0-9][A-Za-z0-9_.:-]*$",
        examples=["E_TRANSCODE_42"],
    )

    @field_validator("error_code")
    @classmethod
    def _normalize_code(cls, v: str | None) -> str | None:
        if v is None:
            return None
        return v.strip().upper()

    @model_validator(mode="after")
    def _code_only_on_error(self):
        if self.error_code and self.level != "ERROR":
            raise ValueError("error_code is only allowed on ERROR lines")
        return self


class LogIngestRequest(BaseModel):
    logs: list[LogIngestItem] = Field(..., min_length=1, max_length=500)


class IngestResultItem(BaseModel):
    accepted: bool
    level: str
    reason: str
    session_id: int | None = None
    segment_id: int | None = None


class LogIngestResponse(BaseModel):
    received: int
    accepted: int
    rejected: int
    results: list[IngestResultItem]


class LogEntryOut(BaseModel):
    id: int
    job_id: str
    shard_id: str
    level: str
    message: str
    generated_at: datetime
    stored_at: datetime
    session_id: int | None = None
    error_code: str | None = None
    segment_id: int | None = None

    model_config = {"from_attributes": True}


class LogQueryResponse(BaseModel):
    job_id: str
    debug_active: bool
    include_debug: bool
    total: int
    items: list[LogEntryOut]


class SampleRunRequest(BaseModel):
    job_id: str = Field(..., min_length=1, max_length=128)
    processes: int = Field(2, ge=1, le=8, description="Local sample processes.")
    lines_per_process: int = Field(10, ge=1, le=200)
    debug_ratio: float = Field(
        0.5, ge=0.0, le=1.0, description="Fraction of lines emitted at DEBUG."
    )
    # Fraction of lines emitted at ERROR with error_code (segmented incident
    # windows). Sampled first, so error_ratio + debug_ratio must stay <= 1.
    error_ratio: float = Field(
        0.0, ge=0.0, le=1.0, description="Fraction of lines emitted as coded ERROR."
    )
    error_code: str = Field(
        "E_TRANSCODE_FAILED",
        min_length=1,
        max_length=64,
        pattern=r"^[A-Za-z0-9][A-Za-z0-9_.:-]*$",
    )
    # Each line is buffered for a random delay up to this many seconds before
    # delivery, exercising the "延后送达" path.
    max_delay_seconds: float = Field(1.5, ge=0.0, le=120.0)
    seed: int | None = None

    @field_validator("error_code")
    @classmethod
    def _normalize_code(cls, v: str) -> str:
        return v.strip().upper()

    @model_validator(mode="after")
    def _ratios_fit(self):
        if self.error_ratio + self.debug_ratio > 1.0:
            raise ValueError("error_ratio + debug_ratio must be <= 1.0")
        return self


class SampleRunOut(BaseModel):
    id: int
    job_id: str
    pid: int | None
    status: str
    processes: int
    lines_per_process: int
    detail: str | None
    created_at: datetime
    finished_at: datetime | None

    model_config = {"from_attributes": True}


class ErrorSegmentOut(BaseModel):
    id: int
    job_id: str
    error_code: str
    started_at: datetime
    ended_at: datetime
    log_count: int
    shards: list[str]
    # Old segment numbers absorbed into this one by late merges; each of them
    # still resolves to this whole segment.
    merged_from: list[int] = []


class ErrorSegmentListResponse(BaseModel):
    job_id: str
    total: int
    items: list[ErrorSegmentOut]


class SegmentDetailResponse(BaseModel):
    segment_id: int
    canonical_segment_id: int
    job_id: str
    error_code: str
    started_at: datetime
    ended_at: datetime
    log_count: int
    shards: list[str]
    merged_from: list[int]
    was_merged: bool


class SegmentLogsResponse(BaseModel):
    segment_id: int
    canonical_segment_id: int
    job_id: str
    error_code: str
    total: int
    items: list[LogEntryOut]
