from __future__ import annotations

import argparse
import json
import random
import time
import urllib.error
import urllib.request
from pathlib import Path

RAW_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"
CONTAINER_RAW_DIR = "/app/data/raw"


def _http_json(method: str, url: str, payload: dict | None = None, timeout: int = 30) -> dict | list:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _count_jobs_by_status(api_url: str, status: str, page_size: int = 500) -> int:
    total = 0
    offset = 0
    while True:
        url = f"{api_url}/jobs?status={status}&limit={page_size}&offset={offset}"
        page = _http_json("GET", url)
        if not isinstance(page, list):
            break
        total += len(page)
        if len(page) < page_size:
            break
        offset += page_size
    return total


def _collect_csv_paths(raw_dir: Path) -> list[str]:
    files = sorted(raw_dir.glob("*.csv"))
    if not files:
        raise SystemExit(
            f"No CSV files found in {raw_dir}. Run `python scripts/prepare_data.py` first."
        )
    return [f"{CONTAINER_RAW_DIR}/{path.name}" for path in files]


def run_load_test(
    total: int,
    failure_rate: float,
    batch_size: int,
    api_url: str,
    poll_interval: float,
    timeout_seconds: float,
    seed: int = 42,
) -> None:
    api_url = api_url.rstrip("/")
    csv_paths = _collect_csv_paths(RAW_DIR)
    rng = random.Random(seed)

    base_completed = _count_jobs_by_status(api_url, "completed")
    base_dead = _count_jobs_by_status(api_url, "dead")

    print(f"Submitting {total} jobs in batches of {batch_size} (failure rate: {failure_rate:.0%})...")
    start = time.monotonic()

    submitted = 0
    while submitted < total:
        current_batch = min(batch_size, total - submitted)
        jobs = [
            {
                "payload": {
                    "file_path": rng.choice(csv_paths),
                    "inject_failure": rng.random() < failure_rate,
                }
            }
            for _ in range(current_batch)
        ]
        _http_json("POST", f"{api_url}/jobs/batch", {"jobs": jobs}, timeout=60)
        submitted += current_batch
        print(f"  Submitted {submitted}/{total}")

    print("Polling until all jobs reach completed or dead (DLQ)...")
    completed = 0
    dead = 0
    deadline = start + timeout_seconds

    while time.monotonic() < deadline:
        completed = _count_jobs_by_status(api_url, "completed") - base_completed
        dead = _count_jobs_by_status(api_url, "dead") - base_dead
        done = completed + dead
        print(f"  Progress: {done}/{total} (completed={completed}, dead={dead})")
        if done >= total:
            break
        time.sleep(poll_interval)

    elapsed = time.monotonic() - start
    jobs_lost = max(0, total - completed - dead)
    throughput = (completed + dead) / elapsed if elapsed > 0 else 0.0

    print("\n--- Load Test Summary ---")
    print(f"Total jobs : {total}")
    print(f"Completed  : {completed}")
    print(f"Dead (DLQ) : {dead}")
    print(f"Jobs lost  : {jobs_lost}")
    print(f"Elapsed    : {elapsed:.2f}s")
    print(f"Throughput : {throughput:.2f} jobs/sec")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Submit a batch load test to the job queue API.")
    parser.add_argument("--total", type=int, default=10000, help="Total number of jobs to submit.")
    parser.add_argument(
        "--failure-rate",
        type=float,
        default=0.10,
        help="Fraction of jobs marked with inject_failure=true (0.0 to 1.0).",
    )
    parser.add_argument("--batch-size", type=int, default=1000, help="Jobs per POST /jobs/batch request.")
    parser.add_argument("--api-url", type=str, default="http://localhost:8000", help="Base URL of the API.")
    parser.add_argument("--poll-interval", type=float, default=2.0, help="Seconds between status polls.")
    parser.add_argument("--timeout", type=float, default=600.0, help="Max seconds to wait for completion.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_load_test(
        total=args.total,
        failure_rate=args.failure_rate,
        batch_size=args.batch_size,
        api_url=args.api_url,
        poll_interval=args.poll_interval,
        timeout_seconds=args.timeout,
    )
