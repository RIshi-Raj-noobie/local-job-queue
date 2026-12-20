from __future__ import annotations

import re
from typing import Any

import pandas as pd


def _normalize_column(name: Any) -> str:
    cleaned = str(name).strip().lower()
    cleaned = re.sub(r"[^a-z0-9]+", "_", cleaned)
    return cleaned.strip("_")


def process_job(payload: dict[str, Any], attempt: int = 1) -> dict[str, Any]:
    if payload.get("inject_failure", False):
        raise RuntimeError("Injected failure")

    fail_until_attempt = payload.get("fail_until_attempt")
    if fail_until_attempt is not None and int(fail_until_attempt) > attempt:
        raise RuntimeError("Injected failure")

    file_path = payload.get("file_path")
    if not file_path:
        raise ValueError("Missing required payload field: file_path")

    df = pd.read_csv(file_path)
    rows_in = int(len(df))

    df.columns = [_normalize_column(col) for col in df.columns]
    df = df.dropna(how="all")

    before_dedup = len(df)
    df = df.drop_duplicates()
    duplicates_removed = int(before_dedup - len(df))

    rows_out = int(len(df))
    null_counts = {col: int(count) for col, count in df.isna().sum().items()}

    return {
        "rows_in": rows_in,
        "rows_out": rows_out,
        "duplicates_removed": duplicates_removed,
        "columns": list(df.columns),
        "null_counts": null_counts,
    }
