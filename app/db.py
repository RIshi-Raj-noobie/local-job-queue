from __future__ import annotations

from datetime import datetime
from typing import Any
from uuid import UUID

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from app.config import get_settings

_pool: ConnectionPool | None = None


def get_pool() -> ConnectionPool:
    global _pool
    if _pool is None:
        settings = get_settings()
        _pool = ConnectionPool(
            conninfo=settings.database_url,
            min_size=1,
            max_size=max(10, settings.worker_concurrency + 4),
            kwargs={"row_factory": dict_row},
            open=True,
        )
    return _pool


def close_pool() -> None:
    global _pool
    if _pool is not None:
        _pool.close()
        _pool = None


def ping_db() -> bool:
    with get_pool().connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
            cur.fetchone()
    return True


def insert_job(job_id: UUID, payload: dict[str, Any], max_retries: int) -> dict[str, Any]:
    query = """
        INSERT INTO jobs (id, status, payload, max_retries)
        VALUES (%s, 'pending', %s, %s)
        RETURNING *
    """
    with get_pool().connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, (job_id, Jsonb(payload), max_retries))
            row = cur.fetchone()
        conn.commit()
    return row


def insert_jobs_batch(jobs: list[tuple[UUID, dict[str, Any], int]]) -> None:
    query = """
        INSERT INTO jobs (id, status, payload, max_retries)
        VALUES (%s, 'pending', %s, %s)
    """
    params = [(job_id, Jsonb(payload), max_retries) for job_id, payload, max_retries in jobs]
    with get_pool().connection() as conn:
        with conn.cursor() as cur:
            cur.executemany(query, params)
        conn.commit()


def update_job(
    job_id: UUID,
    *,
    status: str,
    attempts: int | None = None,
    result: dict[str, Any] | None = None,
    last_error: str | None = None,
    started_at: datetime | None = None,
    completed_at: datetime | None = None,
    clear_error: bool = False,
) -> dict[str, Any] | None:
    assignments: list[str] = ["status = %s"]
    values: list[Any] = [status]

    if attempts is not None:
        assignments.append("attempts = %s")
        values.append(attempts)
    if result is not None:
        assignments.append("result = %s")
        values.append(Jsonb(result))
    if last_error is not None:
        assignments.append("last_error = %s")
        values.append(last_error)
    elif clear_error:
        assignments.append("last_error = NULL")
    if started_at is not None:
        assignments.append("started_at = %s")
        values.append(started_at)
    if completed_at is not None:
        assignments.append("completed_at = %s")
        values.append(completed_at)

    values.append(job_id)
    query = f"UPDATE jobs SET {', '.join(assignments)} WHERE id = %s RETURNING *"
    with get_pool().connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, values)
            row = cur.fetchone()
        conn.commit()
    return row


def get_job(job_id: UUID) -> dict[str, Any] | None:
    with get_pool().connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM jobs WHERE id = %s", (job_id,))
            return cur.fetchone()


def list_jobs(
    status: str | None = None,
    limit: int = 50,
    offset: int = 0,
) -> list[dict[str, Any]]:
    if status:
        query = """
            SELECT * FROM jobs
            WHERE status = %s
            ORDER BY created_at DESC
            LIMIT %s OFFSET %s
        """
        params: tuple[Any, ...] = (status, limit, offset)
    else:
        query = """
            SELECT * FROM jobs
            ORDER BY created_at DESC
            LIMIT %s OFFSET %s
        """
        params = (limit, offset)

    with get_pool().connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, params)
            return list(cur.fetchall())


def list_dlq_jobs(limit: int = 50, offset: int = 0) -> list[dict[str, Any]]:
    return list_jobs(status="dead", limit=limit, offset=offset)
