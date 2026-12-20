from prometheus_client import Counter, Gauge, Histogram

jobs_submitted_total = Counter(
    "jobs_submitted_total",
    "Total number of jobs submitted",
)
jobs_completed_total = Counter(
    "jobs_completed_total",
    "Total number of jobs completed successfully",
)
jobs_failed_total = Counter(
    "jobs_failed_total",
    "Total number of job execution failures",
)
jobs_retried_total = Counter(
    "jobs_retried_total",
    "Total number of jobs scheduled for retry",
)
jobs_dlq_total = Counter(
    "jobs_dlq_total",
    "Total number of jobs moved to the dead-letter queue",
)
job_duration_seconds = Histogram(
    "job_duration_seconds",
    "Job processing duration in seconds",
)
queue_pending_length = Gauge(
    "queue_pending_length",
    "Current number of jobs in queue:pending",
)
queue_retry_length = Gauge(
    "queue_retry_length",
    "Current number of jobs in queue:retry",
)
queue_dlq_length = Gauge(
    "queue_dlq_length",
    "Current number of jobs in queue:dlq",
)


def update_queue_gauges(lengths: dict[str, int]) -> None:
    queue_pending_length.set(lengths["pending"])
    queue_retry_length.set(lengths["retry"])
    queue_dlq_length.set(lengths["dlq"])
