"""PostgreSQL-backed MST job queue primitives.

This module deliberately contains no Telegram client logic. A worker should:
1) enqueue an order only after the admin accepts it,
2) claim a job with a unique worker_id,
3) process the order, then complete_job(),
4) retry_job() for transient failures or fail_job() for terminal failures.

All queue state is durable in PostgreSQL. Claiming uses FOR UPDATE SKIP LOCKED
so concurrent workers do not receive the same queued job.
"""
from __future__ import annotations

from datetime import timedelta
from typing import Any


SCHEMA = """
CREATE TABLE IF NOT EXISTS dm_mst_jobs (
    id BIGSERIAL PRIMARY KEY,
    order_id BIGINT NOT NULL UNIQUE,
    status TEXT NOT NULL DEFAULT 'queued'
        CHECK (status IN ('queued', 'running', 'done', 'failed')),
    attempts INTEGER NOT NULL DEFAULT 0,
    worker_id TEXT,
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ,
    last_error TEXT
);
CREATE INDEX IF NOT EXISTS dm_mst_jobs_claim_idx
    ON dm_mst_jobs(status, available_at, id);
CREATE INDEX IF NOT EXISTS dm_mst_jobs_lease_idx
    ON dm_mst_jobs(status, locked_at);
"""


async def init_queue(db: Any) -> None:
    """Create queue table and indexes; safe to call on every startup."""
    await db.execute(SCHEMA)


async def enqueue_job(db: Any, order_id: int) -> dict:
    """Idempotently enqueue one accepted order."""
    row = await db.fetchrow(
        """
        INSERT INTO dm_mst_jobs(order_id)
        VALUES($1)
        ON CONFLICT(order_id) DO UPDATE
          SET status = CASE
                WHEN dm_mst_jobs.status = 'failed' THEN 'queued'
                ELSE dm_mst_jobs.status
              END,
              available_at = CASE
                WHEN dm_mst_jobs.status = 'failed' THEN now()
                ELSE dm_mst_jobs.available_at
              END,
              attempts = CASE
                WHEN dm_mst_jobs.status = 'failed' THEN 0
                ELSE dm_mst_jobs.attempts
              END,
              worker_id = CASE
                WHEN dm_mst_jobs.status = 'failed' THEN NULL
                ELSE dm_mst_jobs.worker_id
              END,
              locked_at = CASE
                WHEN dm_mst_jobs.status = 'failed' THEN NULL
                ELSE dm_mst_jobs.locked_at
              END,
              last_error = CASE
                WHEN dm_mst_jobs.status = 'failed' THEN NULL
                ELSE dm_mst_jobs.last_error
              END,
              updated_at = now()
        RETURNING *
        """,
        int(order_id),
    )
    return dict(row)


async def claim_job(db: Any, worker_id: str, lease_seconds: int = 900):
    """Atomically claim the next ready job; returns None when queue is empty."""
    if not worker_id or lease_seconds < 30:
        raise ValueError("worker_id required and lease_seconds must be >= 30")
    async with db.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow(
                """
                WITH candidate AS (
                    SELECT id
                    FROM dm_mst_jobs
                    WHERE status = 'queued' AND available_at <= now()
                    ORDER BY available_at, id
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                )
                UPDATE dm_mst_jobs AS job
                SET status = 'running',
                    worker_id = $1,
                    locked_at = now(),
                    attempts = job.attempts + 1,
                    updated_at = now()
                FROM candidate
                WHERE job.id = candidate.id
                RETURNING job.*
                """,
                worker_id,
            )
            return dict(row) if row else None


async def complete_job(db: Any, job_id: int, worker_id: str) -> bool:
    row = await db.fetchrow(
        """
        UPDATE dm_mst_jobs
        SET status='done', completed_at=now(), updated_at=now(),
            worker_id=NULL, locked_at=NULL, last_error=NULL
        WHERE id=$1 AND status='running' AND worker_id=$2
        RETURNING id
        """,
        int(job_id), worker_id,
    )
    return row is not None


async def retry_job(
    db: Any, job_id: int, worker_id: str, error: str, delay_seconds: int = 30
) -> bool:
    """Return a claimed job to the queue after a transient failure."""
    delay = max(1, min(int(delay_seconds), 86400))
    row = await db.fetchrow(
        """
        UPDATE dm_mst_jobs
        SET status='queued', available_at=now() + ($3 * interval '1 second'),
            updated_at=now(), worker_id=NULL, locked_at=NULL,
            last_error=$4
        WHERE id=$1 AND status='running' AND worker_id=$2
        RETURNING id
        """,
        int(job_id), worker_id, delay, str(error)[:1000],
    )
    return row is not None


async def fail_job(db: Any, job_id: int, worker_id: str, error: str) -> bool:
    """Mark a non-retryable/exhausted job failed."""
    row = await db.fetchrow(
        """
        UPDATE dm_mst_jobs
        SET status='failed', updated_at=now(), worker_id=NULL,
            locked_at=NULL, last_error=$3
        WHERE id=$1 AND status='running' AND worker_id=$2
        RETURNING id
        """,
        int(job_id), worker_id, str(error)[:1000],
    )
    return row is not None


async def recover_expired_jobs(db: Any, lease_seconds: int = 900) -> int:
    """Quarantine expired in-flight jobs instead of replaying possibly-created MST orders.

    An interrupted worker may have already created an MST order/QR before the process
    died. Automatically requeueing it could create a duplicate external order. Mark it
    failed for manual reconciliation; explicit retry_job() remains available once safe.
    """
    lease = max(30, int(lease_seconds))
    result = await db.execute(
        """
        UPDATE dm_mst_jobs
        SET status='failed', worker_id=NULL, locked_at=NULL,
            updated_at=now(),
            last_error=COALESCE(last_error, 'Worker lease expired; manual reconciliation required to avoid duplicate MST order')
        WHERE status='running'
          AND locked_at < now() - ($1 * interval '1 second')
        """,
        lease,
    )
    return int(result.rsplit(" ", 1)[-1])


async def queue_snapshot(db: Any) -> dict:
    rows = await db.fetch(
        "SELECT status, count(*)::int AS count FROM dm_mst_jobs GROUP BY status"
    )
    result = {"queued": 0, "running": 0, "done": 0, "failed": 0}
    result.update({r["status"]: r["count"] for r in rows})
    return result
