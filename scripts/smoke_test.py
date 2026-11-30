"""End-to-end smoke test against a running server (base URL via argv).

Scenarios:
 1. INFO works with no DEBUG session; DEBUG is rejected.
 2. Open DEBUG (deadline + cap); two sample processes share the cap.
 3. Revoke -> queued/late DEBUG void; reopen cannot backfill old lines.
 4. Query filter hides DEBUG after revoke while INFO stays visible.
 5. Expired window rejects DEBUG and is lazily marked EXPIRED.
"""
from __future__ import annotations

import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import httpx

BASE = sys.argv[1].rstrip("/")
c = httpx.Client(base_url=BASE, timeout=30)


def check(name: str, cond: bool, detail: str = "") -> None:
    print(f"[{'PASS' if cond else 'FAIL'}] {name} {detail}")
    if not cond:
        sys.exit(1)


# 1. no session ----------------------------------------------------------------
r = c.post(
    "/api/v1/logs",
    json={
        "logs": [
            {"job_id": "smoke", "shard_id": "s0", "level": "INFO", "message": "boot"},
            {"job_id": "smoke", "shard_id": "s0", "level": "DEBUG", "message": "d"},
        ]
    },
)
d = r.json()
check("INFO accepted / DEBUG rejected without session",
      d["accepted"] == 1 and d["rejected"] == 1, str(d["results"]))

# 2. open session --------------------------------------------------------------
deadline = (datetime.now(timezone.utc) + timedelta(minutes=10)).isoformat()
r = c.post("/api/v1/debug/sessions",
           json={"job_id": "smoke", "quota_limit": 5, "expires_at": deadline})
check("open DEBUG 201", r.status_code == 201, r.text)
sid = r.json()["id"]

# duplicate -> 409
r2 = c.post("/api/v1/debug/sessions",
            json={"job_id": "smoke", "quota_limit": 9, "ttl_seconds": 60})
check("duplicate open -> 409", r2.status_code == 409)

# 3. trigger sample processes via the API -------------------------------------
r = c.post("/api/v1/sample-runs",
           json={"job_id": "smoke", "processes": 2, "lines_per_process": 8,
                 "debug_ratio": 0.8, "max_delay_seconds": 0.6, "seed": 42})
check("sample run started 201", r.status_code == 201, r.text)
run_id = r.json()["id"]

for _ in range(60):
    runs = c.get("/api/v1/sample-runs", params={"job_id": "smoke"}).json()
    run = next(x for x in runs if x["id"] == run_id)
    if run["status"] in ("DONE", "FAILED"):
        break
    time.sleep(1)
check("sample run DONE", run["status"] == "DONE", run["detail"][-120:])

sess = c.get("/api/v1/debug/sessions/smoke/active").json()
check("shared quota never exceeded", sess["quota_used"] <= 5,
      f"used={sess['quota_used']}/5")
check("quota filled under contention", sess["quota_used"] == 5,
      f"used={sess['quota_used']}/5")

logs = c.get("/api/v1/logs/smoke", params={"include_debug": "true"}).json()
debug_rows = [x for x in logs["items"] if x["level"] == "DEBUG"]
session_debug = [x for x in debug_rows if x["session_id"] == sid]
check("stored DEBUG rows == charged quota",
      len(session_debug) == sess["quota_used"],
      f"rows={len(session_debug)} used={sess['quota_used']}")
shards = {x["shard_id"] for x in logs["items"]}
check("both shard processes wrote logs",
      {"shard-0", "shard-1"}.issubset(shards), str(shards))
check("INFO still present", any(x["level"] == "INFO" for x in logs["items"]))
check("every DEBUG row carries session provenance",
      all(x["session_id"] is not None for x in debug_rows))

# 4. revoke + late delivery ----------------------------------------------------
late_ts = (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat()
c.post("/api/v1/debug/sessions/smoke/revoke", params={"reason": "incident over"})
r = c.post("/api/v1/logs",
           json={"logs": [{"job_id": "smoke", "shard_id": "s1", "level": "DEBUG",
                           "message": "late buffered line", "generated_at": late_ts}]})
check("late DEBUG after revoke rejected", r.json()["accepted"] == 0,
      r.json()["results"][0]["reason"])

view = c.get("/api/v1/logs/smoke").json()
check("query auto-filters DEBUG after revoke",
      view["include_debug"] is False and all(x["level"] != "DEBUG" for x in view["items"]))
check("INFO remains visible after revoke",
      any(x["level"] == "INFO" for x in view["items"]))

# reopen: old buffered line cannot be backfilled
r = c.post("/api/v1/debug/sessions",
           json={"job_id": "smoke", "quota_limit": 3, "ttl_seconds": 600})
check("reopen after revoke 201", r.status_code == 201)
r = c.post("/api/v1/logs",
           json={"logs": [{"job_id": "smoke", "shard_id": "s1", "level": "DEBUG",
                           "message": "stale", "generated_at": late_ts}]})
check("stale line cannot be backfilled into new window",
      r.json()["accepted"] == 0 and "predates" in r.json()["results"][0]["reason"])
c.post("/api/v1/debug/sessions/smoke/revoke")

# 5. expiry --------------------------------------------------------------------
r = c.post("/api/v1/debug/sessions",
           json={"job_id": "expiry-job", "quota_limit": 2, "ttl_seconds": 2})
check("open short-lived session", r.status_code == 201)
time.sleep(2.5)
r = c.post("/api/v1/logs",
           json={"logs": [{"job_id": "expiry-job", "shard_id": "s",
                           "level": "DEBUG", "message": "late"}]})
check("DEBUG rejected after expiry", r.json()["accepted"] == 0)
lst = c.get("/api/v1/debug/sessions", params={"job_id": "expiry-job"}).json()
check("session lazily marked EXPIRED", lst[0]["status"] == "EXPIRED", lst[0]["status"])

# 6. ERROR error-code incident segments ---------------------------------------
# Unique job per run so the script stays re-runnable against the same DB.
seg_job = f"seg-smoke-{int(time.time())}"
code = "E_TRANSCODE_42"
t0 = datetime.now(timezone.utc) - timedelta(minutes=5)


def coded_error(ts, shard, msg, err_code=code):
    return c.post(
        "/api/v1/logs",
        json={
            "logs": [
                {
                    "job_id": seg_job,
                    "shard_id": shard,
                    "level": "ERROR",
                    "message": msg,
                    "error_code": err_code,
                    "generated_at": ts.isoformat(),
                }
            ]
        },
    ).json()["results"][0]


# window A: two shards within 30s
id_a = coded_error(t0, "shard-0", "a1")["segment_id"]
check("first coded ERROR opens segment 1", isinstance(id_a, int))
check(
    "second shard within 30s joins the same segment",
    coded_error(t0 + timedelta(seconds=20), "shard-1", "a2")["segment_id"] == id_a,
)
# window B: 60s after A's end -> separate segment
id_b = coded_error(t0 + timedelta(seconds=80), "shard-2", "b1")["segment_id"]
check("far ERROR opens a second segment", id_b != id_a)
coded_error(t0 + timedelta(seconds=90), "shard-2", "b2")

segments = c.get(f"/api/v1/error-segments/{seg_job}").json()
check("two segments listed before merge", segments["total"] == 2, str(segments))

# late bridge at t0+50: 40s after A end, 30s before B start -> merges both
merged_id = coded_error(t0 + timedelta(seconds=50), "shard-3", "late bridge")[
    "segment_id"
]
check("bridging ERROR keeps the predecessor segment number", merged_id == id_a)
segments = c.get(f"/api/v1/error-segments/{seg_job}").json()
check("list shows only the merged segment", segments["total"] == 1)
only = segments["items"][0]
check(
    "merged segment spans both windows and counts all logs",
    only["log_count"] == 5 and only["merged_from"] == [id_b],
    str(only),
)
check(
    "merged segment lists every involved shard",
    only["shards"] == ["shard-0", "shard-1", "shard-2", "shard-3"],
    str(only["shards"]),
)

# both old segment numbers return the whole merged segment and its logs
for old in (id_a, id_b):
    detail = c.get(f"/api/v1/error-segments/detail/{old}").json()
    check(
        f"old segment {old} redirects to merged whole",
        detail["canonical_segment_id"] == id_a and detail["log_count"] == 5,
        str(detail),
    )
    logs = c.get(f"/api/v1/error-segments/detail/{old}/logs").json()
    check(f"old segment {old} returns all merged logs", logs["total"] == 5)

check("unknown segment -> 404",
      c.get("/api/v1/error-segments/detail/999999").status_code == 404)

# ERROR without error_code stays outside segmentation
r = c.post("/api/v1/logs",
           json={"logs": [{"job_id": seg_job, "shard_id": "s",
                           "level": "ERROR", "message": "no code"}]})
check("codeless ERROR accepted", r.json()["accepted"] == 1)
check("codeless ERROR creates no segment",
      c.get(f"/api/v1/error-segments/{seg_job}").json()["total"] == 1)
# error_code on non-ERROR is rejected
r = c.post("/api/v1/logs",
           json={"logs": [{"job_id": seg_job, "shard_id": "s",
                           "level": "INFO", "message": "x",
                           "error_code": code}]})
check("error_code on INFO -> 422", r.status_code == 422)

print("\nALL SMOKE CHECKS PASSED")
