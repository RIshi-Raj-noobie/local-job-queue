from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID, uuid4

from fastapi import FastAPI, HTTPException, Query, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, Field

from app import db
from app.config import get_settings
from app.metrics import jobs_submitted_total, update_queue_gauges
from app.queue import RedisQueue

queue = RedisQueue()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    db.get_pool()
    yield
    db.close_pool()


app = FastAPI(title="Local Job Queue API", lifespan=lifespan)


class JobSubmitRequest(BaseModel):
    payload: dict[str, Any] = Field(default_factory=dict)
    max_retries: int | None = Field(default=None, ge=0)


class BatchJobSubmitRequest(BaseModel):
    jobs: list[JobSubmitRequest] = Field(..., min_length=1, max_length=10000)


@app.get("/health")
def health() -> dict[str, str]:
    try:
        db.ping_db()
        queue.ping()
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Dependency check failed: {exc}") from exc
    return {"status": "ok"}


@app.post("/jobs", status_code=201)
def submit_job(request: JobSubmitRequest) -> dict[str, Any]:
    settings = get_settings()
    job_id = uuid4()
    max_retries = request.max_retries if request.max_retries is not None else settings.max_retries
    job = db.insert_job(job_id, request.payload, max_retries)
    queue.enqueue(job_id)
    jobs_submitted_total.inc()
    return job


@app.post("/jobs/batch", status_code=201)
def submit_jobs_batch(request: BatchJobSubmitRequest) -> dict[str, Any]:
    settings = get_settings()
    records: list[tuple[UUID, dict[str, Any], int]] = []
    job_ids: list[str] = []

    for item in request.jobs:
        job_id = uuid4()
        max_retries = item.max_retries if item.max_retries is not None else settings.max_retries
        records.append((job_id, item.payload, max_retries))
        job_ids.append(str(job_id))

    db.insert_jobs_batch(records)
    queue.enqueue_batch(job_ids)
    jobs_submitted_total.inc(len(job_ids))
    return {"submitted": len(job_ids), "job_ids": job_ids}


@app.get("/jobs/{job_id}")
def fetch_job(job_id: UUID) -> dict[str, Any]:
    job = db.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="Job not found")
    return job


@app.get("/jobs")
def list_all_jobs(
    status: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
) -> list[dict[str, Any]]:
    return db.list_jobs(status=status, limit=limit, offset=offset)


@app.get("/dlq")
def list_dlq(
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
) -> list[dict[str, Any]]:
    return db.list_dlq_jobs(limit=limit, offset=offset)


@app.post("/dlq/{job_id}/requeue")
def requeue_dlq_job(job_id: UUID) -> dict[str, Any]:
    job = db.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="Job not found")
    if job["status"] != "dead":
        raise HTTPException(status_code=409, detail="Job is not in the dead-letter queue")

    requeued = queue.requeue_from_dlq(job_id)
    if not requeued:
        queue.enqueue(job_id)

    updated = db.update_job(
        job_id,
        status="pending",
        attempts=0,
        clear_error=True,
    )
    return updated or job


@app.get("/metrics")
def metrics() -> Response:
    try:
        update_queue_gauges(queue.get_queue_lengths())
    except Exception:
        pass
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)
