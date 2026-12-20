from __future__ import annotations

import logging
import signal
import threading
import time
from datetime import datetime, timezone
from uuid import UUID

from prometheus_client import start_http_server

from app import db
from app.config import get_settings
from app.metrics import (
    job_duration_seconds,
    jobs_completed_total,
    jobs_dlq_total,
    jobs_failed_total,
    jobs_retried_total,
    update_queue_gauges,
)
from app.processor import process_job
from app.queue import RedisQueue

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(threadName)s] %(message)s",
)
logger = logging.getLogger(__name__)


def _handle_job(job_id_str: str, queue: RedisQueue, base_backoff: float) -> None:
    try:
        job_id = UUID(job_id_str)
    except ValueError:
        logger.warning("Skipping invalid job id: %s", job_id_str)
        return

    job = db.get_job(job_id)
    if job is None:
        logger.warning("Job %s not found in database", job_id)
        return

    attempts = int(job["attempts"])
    max_retries = int(job["max_retries"])
    now = datetime.now(timezone.utc)
    db.update_job(job_id, status="running", started_at=now)

    start_time = time.perf_counter()
    try:
        result = process_job(job["payload"], attempt=attempts + 1)
    except Exception as exc:
        elapsed = time.perf_counter() - start_time
        job_duration_seconds.observe(elapsed)
        jobs_failed_total.inc()

        next_attempts = attempts + 1
        error_msg = str(exc)
        if next_attempts < max_retries:
            delay = base_backoff * (2 ** (next_attempts - 1))
            db.update_job(
                job_id,
                status="pending",
                attempts=next_attempts,
                last_error=error_msg,
            )
            queue.schedule_retry(job_id, delay)
            jobs_retried_total.inc()
            logger.info(
                "Job %s failed (attempt %d/%d); retrying in %.2fs",
                job_id,
                next_attempts,
                max_retries,
                delay,
            )
        else:
            db.update_job(
                job_id,
                status="dead",
                attempts=next_attempts,
                last_error=error_msg,
                completed_at=datetime.now(timezone.utc),
            )
            queue.push_dlq(job_id)
            jobs_dlq_total.inc()
            logger.error(
                "Job %s failed permanently (attempt %d/%d); moved to DLQ",
                job_id,
                next_attempts,
                max_retries,
            )
    else:
        elapsed = time.perf_counter() - start_time
        job_duration_seconds.observe(elapsed)
        db.update_job(
            job_id,
            status="completed",
            attempts=attempts + 1,
            result=result,
            clear_error=True,
            completed_at=datetime.now(timezone.utc),
        )
        jobs_completed_total.inc()
        logger.info("Job %s completed in %.3fs", job_id, elapsed)


def _retry_promoter_loop(queue: RedisQueue, stop_event: threading.Event) -> None:
    while not stop_event.is_set():
        try:
            promoted = queue.promote_due_retries()
            if promoted:
                logger.info("Promoted %d due retries to pending queue", promoted)
            update_queue_gauges(queue.get_queue_lengths())
        except Exception as exc:
            logger.error("Error in retry promoter loop: %s", exc)
        stop_event.wait(0.5)


def _worker_loop(queue: RedisQueue, base_backoff: float, stop_event: threading.Event) -> None:
    while not stop_event.is_set():
        try:
            job_id = queue.dequeue(timeout=1)
        except Exception as exc:
            logger.error("Error dequeuing job: %s", exc)
            stop_event.wait(1.0)
            continue
        if job_id is None:
            continue
        _handle_job(job_id, queue, base_backoff)


def main() -> None:
    settings = get_settings()
    db.get_pool()
    queue = RedisQueue()
    stop_event = threading.Event()

    def _shutdown(_signum: int, _frame: object) -> None:
        logger.info("Shutdown signal received")
        stop_event.set()

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    start_http_server(8001)
    logger.info(
        "Worker started with concurrency=%d, metrics on :8001",
        settings.worker_concurrency,
    )

    promoter = threading.Thread(
        target=_retry_promoter_loop,
        args=(queue, stop_event),
        name="retry-promoter",
        daemon=True,
    )
    promoter.start()

    workers = [
        threading.Thread(
            target=_worker_loop,
            args=(queue, settings.base_backoff_seconds, stop_event),
            name=f"worker-{idx}",
        )
        for idx in range(settings.worker_concurrency)
    ]
    for worker in workers:
        worker.start()

    for worker in workers:
        worker.join()
    promoter.join(timeout=2)
    db.close_pool()
    logger.info("Worker stopped")


if __name__ == "__main__":
    main()
