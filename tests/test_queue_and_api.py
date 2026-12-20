from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient

from app import api, db
from app.processor import process_job
from app.worker import _handle_job


class FakeQueue:
    def __init__(self) -> None:
        self.pending: list[str] = []
        self.retries: list[tuple[str, float]] = []
        self.dlq: list[str] = []

    def ping(self) -> bool:
        return True

    def enqueue(self, job_id: str | UUID) -> None:
        self.pending.append(str(job_id))

    def enqueue_batch(self, job_ids: list[str | UUID]) -> None:
        self.pending.extend(str(jid) for jid in job_ids)

    def schedule_retry(self, job_id: str | UUID, delay_seconds: float) -> None:
        self.retries.append((str(job_id), delay_seconds))

    def push_dlq(self, job_id: str | UUID) -> None:
        self.dlq.append(str(job_id))

    def requeue_from_dlq(self, job_id: str | UUID) -> bool:
        job_id_str = str(job_id)
        if job_id_str in self.dlq:
            self.dlq.remove(job_id_str)
            self.pending.append(job_id_str)
            return True
        return False

    def get_queue_lengths(self) -> dict[str, int]:
        return {
            "pending": len(self.pending),
            "retry": len(self.retries),
            "dlq": len(self.dlq),
        }


class FakeJobStore:
    def __init__(self) -> None:
        self.jobs: dict[str, dict[str, Any]] = {}

    def get_pool(self) -> None:
        return None

    def close_pool(self) -> None:
        return None

    def ping_db(self) -> bool:
        return True

    def insert_job(self, job_id: UUID, payload: dict[str, Any], max_retries: int) -> dict[str, Any]:
        record: dict[str, Any] = {
            "id": str(job_id),
            "status": "pending",
            "payload": payload,
            "result": None,
            "attempts": 0,
            "max_retries": max_retries,
            "last_error": None,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "started_at": None,
            "completed_at": None,
        }
        self.jobs[str(job_id)] = record
        return record

    def insert_jobs_batch(self, records: list[tuple[UUID, dict[str, Any], int]]) -> None:
        for job_id, payload, max_retries in records:
            self.insert_job(job_id, payload, max_retries)

    def get_job(self, job_id: UUID) -> dict[str, Any] | None:
        return self.jobs.get(str(job_id))

    def update_job(
        self,
        job_id: UUID,
        *,
        status: str | None = None,
        attempts: int | None = None,
        result: dict[str, Any] | None = None,
        last_error: str | None = None,
        clear_error: bool = False,
        started_at: datetime | None = None,
        completed_at: datetime | None = None,
    ) -> dict[str, Any] | None:
        record = self.jobs.get(str(job_id))
        if record is None:
            return None
        if status is not None:
            record["status"] = status
        if attempts is not None:
            record["attempts"] = attempts
        if result is not None:
            record["result"] = result
        if clear_error:
            record["last_error"] = None
        elif last_error is not None:
            record["last_error"] = last_error
        if started_at is not None:
            record["started_at"] = started_at.isoformat()
        if completed_at is not None:
            record["completed_at"] = completed_at.isoformat()
        return record

    def list_jobs(
        self,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[dict[str, Any]]:
        items = list(self.jobs.values())
        if status is not None:
            items = [j for j in items if j["status"] == status]
        return items[offset : offset + limit]

    def list_dlq_jobs(self, limit: int = 50, offset: int = 0) -> list[dict[str, Any]]:
        return self.list_jobs(status="dead", limit=limit, offset=offset)


def test_processor_normalizes_dedups_and_drops_empty_rows(tmp_path: Path) -> None:
    csv_file = tmp_path / "sample.csv"
    csv_file.write_text(
        " City Name , PM2.5 (ug/m3) ,Notes\n"
        "Delhi,120.5,\n"
        "Delhi,120.5,\n"
        ",,\n"
        "Mumbai,45.0,ok\n",
        encoding="utf-8",
    )

    report = process_job({"file_path": str(csv_file)})

    assert report["rows_in"] == 4
    assert report["rows_out"] == 2
    assert report["duplicates_removed"] == 1
    assert report["columns"] == ["city_name", "pm2_5_ug_m3", "notes"]
    assert report["null_counts"] == {"city_name": 0, "pm2_5_ug_m3": 0, "notes": 1}


def test_processor_inject_failure_raises_runtime_error() -> None:
    with pytest.raises(RuntimeError, match="Injected failure"):
        process_job({"inject_failure": True})


def test_processor_fail_until_attempt() -> None:
    with pytest.raises(RuntimeError, match="Injected failure"):
        process_job({"fail_until_attempt": 3}, attempt=2)


def test_processor_missing_file_path_raises_value_error() -> None:
    with pytest.raises(ValueError, match="file_path"):
        process_job({})


@pytest.mark.parametrize(
    ("attempts", "expected_delay"),
    [
        (0, 1.0),
        (1, 2.0),
        (2, 4.0),
        (3, 8.0),
    ],
)
def test_worker_schedules_retry_with_exponential_backoff(
    monkeypatch: pytest.MonkeyPatch,
    attempts: int,
    expected_delay: float,
) -> None:
    store = FakeJobStore()
    queue = FakeQueue()
    job_id = uuid4()
    job = store.insert_job(job_id, {"inject_failure": True}, max_retries=5)
    job["attempts"] = attempts

    monkeypatch.setattr(db, "get_job", store.get_job)
    monkeypatch.setattr(db, "update_job", store.update_job)

    _handle_job(str(job_id), queue, base_backoff=1.0)  # type: ignore[arg-type]

    updated = store.get_job(job_id)
    assert updated is not None
    assert updated["status"] == "pending"
    assert updated["attempts"] == attempts + 1
    assert updated["last_error"] == "Injected failure"
    assert queue.retries == [(str(job_id), expected_delay)]
    assert queue.dlq == []


def test_worker_moves_job_to_dlq_at_max_retries(monkeypatch: pytest.MonkeyPatch) -> None:
    store = FakeJobStore()
    queue = FakeQueue()
    job_id = uuid4()
    job = store.insert_job(job_id, {"inject_failure": True}, max_retries=5)
    job["attempts"] = 4

    monkeypatch.setattr(db, "get_job", store.get_job)
    monkeypatch.setattr(db, "update_job", store.update_job)

    _handle_job(str(job_id), queue, base_backoff=1.0)  # type: ignore[arg-type]

    updated = store.get_job(job_id)
    assert updated is not None
    assert updated["status"] == "dead"
    assert updated["attempts"] == 5
    assert updated["completed_at"] is not None
    assert queue.retries == []
    assert queue.dlq == [str(job_id)]


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> tuple[TestClient, FakeJobStore, FakeQueue]:
    store = FakeJobStore()
    fake_queue = FakeQueue()

    monkeypatch.setattr(api, "queue", fake_queue)
    monkeypatch.setattr(db, "get_pool", store.get_pool)
    monkeypatch.setattr(db, "close_pool", store.close_pool)
    monkeypatch.setattr(db, "ping_db", store.ping_db)
    monkeypatch.setattr(db, "insert_job", store.insert_job)
    monkeypatch.setattr(db, "insert_jobs_batch", store.insert_jobs_batch)
    monkeypatch.setattr(db, "get_job", store.get_job)
    monkeypatch.setattr(db, "update_job", store.update_job)
    monkeypatch.setattr(db, "list_jobs", store.list_jobs)
    monkeypatch.setattr(db, "list_dlq_jobs", store.list_dlq_jobs)

    return TestClient(api.app), store, fake_queue


def test_health_endpoint(client: tuple[TestClient, FakeJobStore, FakeQueue]) -> None:
    http, _, _ = client
    resp = http.get("/health")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}


def test_submit_and_fetch_job(client: tuple[TestClient, FakeJobStore, FakeQueue]) -> None:
    http, _, fake_queue = client
    create_resp = http.post("/jobs", json={"payload": {"file_path": "data.csv"}, "max_retries": 3})
    assert create_resp.status_code == 201
    created = create_resp.json()
    assert created["status"] == "pending"
    assert created["max_retries"] == 3
    assert fake_queue.pending == [created["id"]]

    get_resp = http.get(f"/jobs/{created['id']}")
    assert get_resp.status_code == 200
    assert get_resp.json()["id"] == created["id"]

    missing_resp = http.get(f"/jobs/{uuid4()}")
    assert missing_resp.status_code == 404


def test_submit_jobs_batch(client: tuple[TestClient, FakeJobStore, FakeQueue]) -> None:
    http, _, fake_queue = client
    resp = http.post(
        "/jobs/batch",
        json={
            "jobs": [
                {"payload": {"file_path": "a.csv"}},
                {"payload": {"file_path": "b.csv"}, "max_retries": 2},
            ]
        },
    )
    assert resp.status_code == 201
    body = resp.json()
    assert body["submitted"] == 2
    assert len(body["job_ids"]) == 2
    assert fake_queue.pending == body["job_ids"]


def test_dlq_list_and_requeue(client: tuple[TestClient, FakeJobStore, FakeQueue]) -> None:
    http, store, fake_queue = client
    job_id = uuid4()
    job = store.insert_job(job_id, {"file_path": "bad.csv"}, max_retries=5)
    job["status"] = "dead"
    job["attempts"] = 5
    job["last_error"] = "Injected failure"
    fake_queue.push_dlq(job_id)

    dlq_resp = http.get("/dlq")
    assert dlq_resp.status_code == 200
    assert [item["id"] for item in dlq_resp.json()] == [str(job_id)]

    requeue_resp = http.post(f"/dlq/{job_id}/requeue")
    assert requeue_resp.status_code == 200
    requeued = requeue_resp.json()
    assert requeued["status"] == "pending"
    assert requeued["attempts"] == 0
    assert requeued["last_error"] is None
    assert str(job_id) in fake_queue.pending
    assert str(job_id) not in fake_queue.dlq


def test_metrics_endpoint(client: tuple[TestClient, FakeJobStore, FakeQueue]) -> None:
    http, _, _ = client
    resp = http.get("/metrics")
    assert resp.status_code == 200
    assert "jobs_submitted_total" in resp.text
    assert "queue_dlq_length" in resp.text
