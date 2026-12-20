# Local Job Queue

[![CI](https://github.com/RIshi-Raj-noobie/local-job-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/RIshi-Raj-noobie/local-job-queue/actions/workflows/ci.yml)

A distributed, locally runnable job queue built with FastAPI, Redis, PostgreSQL, Prometheus, and Grafana. It handles concurrent CSV processing jobs with exponential backoff retries, a dead-letter queue (DLQ), and real-time queue metrics.

## Architecture

- **API (`app/api.py`)**: FastAPI REST service for submitting jobs, inspecting job status, managing the DLQ, and exposing `/metrics`.
- **Queue (`app/queue.py`)**: Redis-backed queues for pending (`queue:pending`), delayed retries (`queue:retry` sorted set), and dead-letter jobs (`queue:dlq`).
- **Job Store (`app/db.py`)**: PostgreSQL persistence for job payloads, status transitions, attempt counts, errors, and processing summaries.
- **Worker (`app/worker.py`)**: Multi-threaded consumer with a background retry promoter. Failed jobs are rescheduled with exponential backoff (`BASE_BACKOFF_SECONDS * 2**(attempt - 1)`) until `max_retries` (default `5`), after which they move to the DLQ.
- **Processor (`app/processor.py`)**: Pandas-based CSV processor that normalizes column names, drops empty rows, removes duplicates, and reports null counts. Supports injected failures for resilience testing.
- **Monitoring**: Prometheus scrapes API and worker metrics, visualized in a provisioned Grafana dashboard.

## Quickstart

```bash
cp .env.example .env
docker compose up --build -d
```

Prepare the sample data and run the load test:

```bash
python -m scripts.prepare_data
python -m scripts.load_test
```

Service URLs:

- API: `http://localhost:8000`
- Prometheus: `http://localhost:9090`
- Grafana: `http://localhost:3000`

## API Endpoints

| Method | Path | Description |
| --- | --- | --- |
| `GET` | `/health` | Check PostgreSQL and Redis connectivity |
| `POST` | `/jobs` | Submit a single job |
| `POST` | `/jobs/batch` | Submit a batch of jobs (up to 10,000) |
| `GET` | `/jobs` | List jobs with optional `status`, `limit`, and `offset` |
| `GET` | `/jobs/{id}` | Fetch a single job by ID |
| `GET` | `/dlq` | List jobs in the dead-letter queue |
| `POST` | `/dlq/{id}/requeue` | Reset attempts and requeue a DLQ job |
| `GET` | `/metrics` | Prometheus metrics endpoint |

## Verified Load Test Results

Measured against the local Docker Compose stack:

- **Total jobs**: 10,000
- **Injected failure rate**: 10%
- **Completed**: 8,980
- **DLQ (after 5 retries)**: 1,020
- **Jobs lost**: 0
- **Elapsed time**: 90.37s
- **Throughput**: 110.66 jobs/sec

## Running Tests

The unit and API test suite uses mocks and fakes so it runs without live containers:

```bash
pytest
```

## License

Licensed under the [MIT License](LICENSE).
