from __future__ import annotations

import time
from uuid import UUID

import redis

from app.config import get_settings

PENDING_QUEUE = "queue:pending"
RETRY_QUEUE = "queue:retry"
DLQ_QUEUE = "queue:dlq"


class RedisQueue:
    def __init__(self, redis_url: str | None = None) -> None:
        url = redis_url or get_settings().redis_url
        self.client = redis.Redis.from_url(url, decode_responses=True)

    def ping(self) -> bool:
        return bool(self.client.ping())

    def enqueue(self, job_id: str | UUID) -> None:
        self.client.lpush(PENDING_QUEUE, str(job_id))

    def enqueue_batch(self, job_ids: list[str | UUID]) -> None:
        if not job_ids:
            return
        pipe = self.client.pipeline(transaction=False)
        for job_id in job_ids:
            pipe.lpush(PENDING_QUEUE, str(job_id))
        pipe.execute()

    def dequeue(self, timeout: int = 1) -> str | None:
        item = self.client.brpop(PENDING_QUEUE, timeout=timeout)
        if item is None:
            return None
        return item[1]

    def schedule_retry(self, job_id: str | UUID, delay_seconds: float) -> None:
        run_at = time.time() + max(0.0, delay_seconds)
        self.client.zadd(RETRY_QUEUE, {str(job_id): run_at})

    def promote_due_retries(self, batch_size: int = 100) -> int:
        now = time.time()
        due_ids = self.client.zrangebyscore(RETRY_QUEUE, "-inf", now, start=0, num=batch_size)
        if not due_ids:
            return 0
        pipe = self.client.pipeline(transaction=True)
        for job_id in due_ids:
            pipe.zrem(RETRY_QUEUE, job_id)
            pipe.lpush(PENDING_QUEUE, job_id)
        pipe.execute()
        return len(due_ids)

    def push_dlq(self, job_id: str | UUID) -> None:
        self.client.lpush(DLQ_QUEUE, str(job_id))

    def requeue_from_dlq(self, job_id: str | UUID) -> bool:
        job_id_str = str(job_id)
        removed = self.client.lrem(DLQ_QUEUE, 1, job_id_str)
        if removed:
            self.client.lpush(PENDING_QUEUE, job_id_str)
            return True
        return False

    def get_queue_lengths(self) -> dict[str, int]:
        pipe = self.client.pipeline(transaction=False)
        pipe.llen(PENDING_QUEUE)
        pipe.zcard(RETRY_QUEUE)
        pipe.llen(DLQ_QUEUE)
        pending, retry, dlq = pipe.execute()
        return {"pending": int(pending), "retry": int(retry), "dlq": int(dlq)}
