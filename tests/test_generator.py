"""Unit tests for synthetic multi-partner dataset generation."""

from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest

from ingestion.generator import generate_datasets


def test_generate_datasets_is_deterministic(tmp_path: Path) -> None:
    dir_a = tmp_path / "run_a"
    dir_b = tmp_path / "run_b"

    events_a, segs_a = generate_datasets(dir_a, num_users=120, num_events=300, seed=99)
    events_b, segs_b = generate_datasets(dir_b, num_users=120, num_events=300, seed=99)

    assert events_a.read_text(encoding="utf-8") == events_b.read_text(encoding="utf-8")
    assert segs_a.read_text(encoding="utf-8") == segs_b.read_text(encoding="utf-8")


def test_generate_datasets_schema_and_volume(tmp_path: Path) -> None:
    events_path, segments_path = generate_datasets(tmp_path, num_users=150, num_events=400, seed=42)

    events = [json.loads(line) for line in events_path.read_text(encoding="utf-8").splitlines()]
    assert len(events) == 400
    assert {"event_id", "partner_id", "user_email", "event_type"}.issubset(events[0].keys())

    with segments_path.open("r", encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
    assert len(rows) > 150
    assert any(r["segment_name"] == "SMALL_COHORT_VIP" for r in rows)


def test_generate_datasets_rejects_non_positive_counts(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        generate_datasets(tmp_path, num_users=0, num_events=10)
    with pytest.raises(ValueError):
        generate_datasets(tmp_path, num_users=10, num_events=-5)
