"""Tests for ERROR error-code incident segments.

Covers:
  * basic 30s-gap segmentation (multi-shard segment, gap split, separate codes)
  * late-arriving ERROR bridging two segments -> single merged segment, both
    old segment numbers still resolve to the whole merged segment and its logs
  * single-segment log lookup is index-only (no full job-log scan)
  * concurrent ingestion keeps log/segment invariants and never double-merges
  * failed write rolls back both the log and the segment state
"""
from __future__ import annotations

import threading
from datetime import datetime, timedelta, timezone

from sqlalchemy import event

from app import services
from app.database import get_engine, get_sessionmaker
from app.models import ErrorSegment, LogEntry

CODE = "E_TRANSCODE_42"
BASE = datetime(2026, 11, 30, 10, 0, 0, tzinfo=timezone.utc)


def _parse(ts: str) -> datetime:
    """Parse an API timestamp; SQLite stores naive values (treat as UTC)."""
    dt = datetime.fromisoformat(ts)
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _error(client, job, shard, ts, code=CODE, message="boom"):
    r = client.post(
        "/api/v1/logs",
        json={
            "logs": [
                {
                    "job_id": job,
                    "shard_id": shard,
                    "level": "ERROR",
                    "message": message,
                    "error_code": code,
                    "generated_at": ts.isoformat(),
                }
            ]
        },
    )
    assert r.status_code == 200, r.text
    item = r.json()["results"][0]
    assert item["accepted"], item["reason"]
    return item["segment_id"]


def _list(client, job, code=None):
    params = {"error_code": code} if code else {}
    return client.get(f"/api/v1/error-segments/{job}", params=params).json()


def test_basic_segmentation_gap_split_and_shards(client):
    job = "job-seg-basic"
    # shard-a @0s, shard-b @20s (gap 20 <= 30 -> same segment), shard-a @55s
    # (gap 35 > 30 -> new segment).
    s1 = _error(client, job, "shard-a", BASE)
    s2 = _error(client, job, "shard-b", BASE + timedelta(seconds=20))
    s3 = _error(client, job, "shard-a", BASE + timedelta(seconds=55))
    assert s1 == s2
    assert s3 != s1

    data = _list(client, job)
    assert data["total"] == 2
    # newest first
    assert data["items"][0]["id"] == s3
    first, second = data["items"][1], data["items"][0]
    assert _parse(first["started_at"]) == BASE
    assert _parse(first["ended_at"]) == BASE + timedelta(seconds=20)
    assert first["shards"] == ["shard-a", "shard-b"]
    assert first["log_count"] == 2
    assert second["shards"] == ["shard-a"]
    assert second["log_count"] == 1

    # boundary: exactly 30s apart stays in the same segment
    job2 = "job-seg-boundary"
    b1 = _error(client, job2, "s", BASE)
    b2 = _error(client, job2, "s", BASE + timedelta(seconds=30))
    assert b1 == b2
    b3 = _error(client, job2, "s", BASE + timedelta(seconds=61))
    assert b3 != b1

    # different error codes segment independently, even on one job
    job3 = "job-seg-codes"
    c1 = _error(client, job3, "s", BASE, code="CODE_X")
    c2 = _error(client, job3, "s", BASE + timedelta(seconds=5), code="CODE_Y")
    assert c1 != c2
    listing = _list(client, job3)
    assert {i["error_code"] for i in listing["items"]} == {"CODE_X", "CODE_Y"}
    only_x = _list(client, job3, code="CODE_X")
    assert only_x["total"] == 1 and only_x["items"][0]["id"] == c1


def test_late_error_merges_two_segments_and_old_ids_keep_working(client):
    job = "job-seg-merge"
    # Segment 1: t=0..10 ; Segment 2: t=70..80 (60s gap -> two segments).
    seg_a = _error(client, job, "shard-0", BASE)
    _error(client, job, "shard-1", BASE + timedelta(seconds=10))
    seg_b = _error(client, job, "shard-2", BASE + timedelta(seconds=70))
    _error(client, job, "shard-3", BASE + timedelta(seconds=80))
    assert seg_a != seg_b
    assert _list(client, job)["total"] == 2

    # Late line at t=40 bridges both (gaps 30 and 30) -> one merged segment.
    merged = _error(
        client, job, "shard-4", BASE + timedelta(seconds=40), message="late bridge"
    )
    assert merged == seg_a  # predecessor survives

    listing = _list(client, job)
    assert listing["total"] == 1, "list must show only the merged segment"
    survivor = listing["items"][0]
    assert survivor["id"] == seg_a
    assert _parse(survivor["started_at"]) == BASE
    assert _parse(survivor["ended_at"]) == BASE + timedelta(seconds=80)
    assert survivor["log_count"] == 5
    assert survivor["shards"] == [f"shard-{i}" for i in range(5)]
    assert survivor["merged_from"] == [seg_b]

    # Both old segment numbers resolve to the whole merged segment.
    for old_id in (seg_a, seg_b):
        detail = client.get(f"/api/v1/error-segments/detail/{old_id}").json()
        assert detail["canonical_segment_id"] == seg_a
        assert detail["log_count"] == 5
        assert detail["was_merged"] is (old_id == seg_b)
        logs = client.get(
            f"/api/v1/error-segments/detail/{old_id}/logs"
        ).json()
        assert logs["total"] == 5
        assert logs["canonical_segment_id"] == seg_a
        # logs span both former windows, in generated_at order
        times = [x["generated_at"] for x in logs["items"]]
        assert times == sorted(times)
        assert {x["shard_id"] for x in logs["items"]} == {
            f"shard-{i}" for i in range(5)
        }

    # Unknown segment -> 404
    resp = client.get("/api/v1/error-segments/detail/999999/logs")
    assert resp.status_code == 404


def test_inside_span_late_line_does_not_split(client):
    job = "job-seg-inside"
    # Build a wide span through a merge: A=[0..10], B=[70..80], bridge t=40.
    first = _error(client, job, "s", BASE)
    _error(client, job, "s", BASE + timedelta(seconds=10))
    other = _error(client, job, "s", BASE + timedelta(seconds=70))
    _error(client, job, "s", BASE + timedelta(seconds=80))
    bridge = _error(client, job, "s", BASE + timedelta(seconds=40))
    assert bridge == first and other != first
    assert _list(client, job)["total"] == 1

    # A late line whose timestamp now falls inside the merged [0..80] span.
    late = _error(client, job, "s", BASE + timedelta(seconds=50))
    assert late == first
    assert _list(client, job)["total"] == 1
    detail = client.get(f"/api/v1/error-segments/detail/{first}").json()
    assert detail["log_count"] == 6
    assert _parse(detail["started_at"]) == BASE
    assert _parse(detail["ended_at"]) == BASE + timedelta(seconds=80)


def test_segment_log_lookup_does_not_scan_job_logs(client):
    job = "job-seg-noscan"
    seg_id = _error(client, job, "s", BASE)
    # A large, unrelated log volume for the same job.
    client.post(
        "/api/v1/logs",
        json={
            "logs": [
                {
                    "job_id": job,
                    "shard_id": "s",
                    "level": "INFO",
                    "message": f"noise {i}",
                    "generated_at": (BASE + timedelta(seconds=i)).isoformat(),
                }
                for i in range(200)
            ]
            + [
                {
                    "job_id": job,
                    "shard_id": "s",
                    "level": "ERROR",
                    "message": "un-coded error",
                    "generated_at": BASE.isoformat(),
                }
            ]
        },
    )

    statements: list[str] = []
    engine = get_engine()

    @event.listens_for(engine, "before_cursor_execute")
    def _capture(conn, cursor, statement, params, context, executemany):
        statements.append(statement)

    resp = client.get(f"/api/v1/error-segments/detail/{seg_id}/logs")
    event.remove(engine, "before_cursor_execute", _capture)
    assert resp.status_code == 200
    assert resp.json()["total"] == 1

    log_queries = [
        q
        for q in statements
        if "log_entries" in q.lower() and "select" in q.lower()
    ]
    assert log_queries, "expected a log_entries SELECT"
    # Index-only segment lookup: filter by segment_id, never a job_id scan.
    assert all("segment_id" in q for q in log_queries), log_queries
    assert all(
        "job_id" not in q.lower().split("where")[1] for q in log_queries
    ), log_queries


def test_concurrent_coded_errors_keep_segments_consistent(client):
    job = "job-seg-concurrent"
    n_threads, per_thread = 12, 8
    barrier = threading.Barrier(n_threads)

    def writer(t: int):
        barrier.wait()
        with get_sessionmaker()() as db:
            for i in range(per_thread):
                # All lines within one 30s window -> must land in one segment.
                ts = BASE + timedelta(seconds=(i * 2) + (t % 3))
                services.ingest_one(
                    db,
                    job_id=job,
                    shard_id=f"shard-{t % 4}",
                    level="ERROR",
                    message=f"t{t}-{i}",
                    generated_at=ts,
                    error_code=CODE,
                )

    threads = [threading.Thread(target=writer, args=(t,)) for t in range(n_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    with get_sessionmaker()() as db:
        logs = db.query(LogEntry).filter_by(
            job_id=job, level="ERROR", error_code=CODE
        )
        assert logs.count() == n_threads * per_thread
        segments = db.query(ErrorSegment).filter_by(job_id=job).all()
        live = [s for s in segments if s.merged_into is None]
        absorbed = [s for s in segments if s.merged_into is not None]
        # Everything is within 30s adjacency: one visible segment.
        assert len(live) == 1, [s.id for s in live]
        canonical = live[0]
        assert canonical.log_count == n_threads * per_thread
        # Every stored row points at the canonical segment or one it absorbed.
        member_ids = {canonical.id, *(s.id for s in absorbed)}
        row_segments = {r.segment_id for r in logs.all()}
        assert row_segments <= member_ids
        # No dangling redirection chains: every absorbed row points at the
        # single live segment.
        assert all(s.merged_into == canonical.id for s in absorbed)

    # The API view and log lookup agree.
    listing = _list(client, job)
    assert listing["total"] == 1
    logs_resp = client.get(
        f"/api/v1/error-segments/detail/{canonical.id}/logs"
    ).json()
    assert logs_resp["total"] == n_threads * per_thread


def test_failed_write_preserves_previous_segments(client, monkeypatch):
    job = "job-seg-fail"
    seg_id = _error(client, job, "s", BASE)
    _error(client, job, "s", BASE + timedelta(seconds=10))
    before = client.get(f"/api/v1/error-segments/detail/{seg_id}").json()
    assert before["log_count"] == 2

    monkeypatch.setenv("FAIL_EVERY_NTH_ERROR", "1")
    from app.config import get_settings

    get_settings.cache_clear()
    services.reset_error_fail_counter()

    r = client.post(
        "/api/v1/logs",
        json={
            "logs": [
                {
                    "job_id": job,
                    "shard_id": "s",
                    "level": "ERROR",
                    "message": "will fail",
                    "error_code": CODE,
                    "generated_at": (BASE + timedelta(seconds=20)).isoformat(),
                }
            ]
        },
    )
    data = r.json()
    assert data["accepted"] == 0
    assert "rolled back" in data["results"][0]["reason"]

    monkeypatch.setenv("FAIL_EVERY_NTH_ERROR", "0")
    get_settings.cache_clear()

    # Segment and log state are exactly as before the failed write.
    after = client.get(f"/api/v1/error-segments/detail/{seg_id}").json()
    assert after["log_count"] == before["log_count"] == 2
    with get_sessionmaker()() as db:
        assert (
            db.query(LogEntry)
            .filter_by(job_id=job, level="ERROR", error_code=CODE)
            .count()
            == 2
        )

    # A subsequent good write extends the segment normally.
    new_seg = _error(client, job, "s", BASE + timedelta(seconds=25))
    assert new_seg == seg_id
    assert (
        client.get(f"/api/v1/error-segments/detail/{seg_id}").json()["log_count"]
        == 3
    )


def test_error_code_only_allowed_on_error_and_optional(client):
    r = client.post(
        "/api/v1/logs",
        json={
            "logs": [
                {
                    "job_id": "job-guard",
                    "shard_id": "s",
                    "level": "INFO",
                    "message": "x",
                    "error_code": "CODE_X",
                }
            ]
        },
    )
    assert r.status_code == 422

    # ERROR without a code still works and creates no segment
    r = client.post(
        "/api/v1/logs",
        json={
            "logs": [
                {
                    "job_id": "job-guard",
                    "shard_id": "s",
                    "level": "ERROR",
                    "message": "plain error",
                }
            ]
        },
    )
    assert r.status_code == 200 and r.json()["accepted"] == 1
    assert _list(client, "job-guard")["total"] == 0
    with get_sessionmaker()() as db:
        row = (
            db.query(LogEntry)
            .filter_by(job_id="job-guard", level="ERROR")
            .one()
        )
        assert row.error_code is None and row.segment_id is None
