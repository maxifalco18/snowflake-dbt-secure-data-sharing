"""End-to-end DuckDB verification of ingestion idempotency and Clean-Room k-anonymity."""

from __future__ import annotations

from pathlib import Path

from ingestion.generator import generate_datasets
from ingestion.stage_loader import hash_pii_email, run_local_pipeline


def test_end_to_end_idempotency_and_k_anonymity(tmp_path: Path) -> None:
    events_path, segments_path = generate_datasets(
        tmp_path / "landing", num_users=500, num_events=2500, seed=7
    )
    db_file = tmp_path / "partner_collab.duckdb"

    conn, first_run = run_local_pipeline(
        events_path, segments_path, db_path=db_file, min_group_size=50
    )
    conn.close()

    # Re-running with the exact same landing files must not duplicate rows.
    conn_second, second_run = run_local_pipeline(
        events_path, segments_path, db_path=db_file, min_group_size=50
    )
    try:
        assert first_run.raw_events_loaded == 2500
        assert second_run.raw_events_loaded == 2500
        assert second_run.dedup_events_count == first_run.dedup_events_count

        # Verify SMALL_COHORT_VIP (< 50 users) is suppressed by Clean-Room threshold.
        assert second_run.suppressed_small_cohorts_count > 0
        assert second_run.clean_room_cohorts_count > 0

        leaked_small = conn_second.execute(
            """
            SELECT COUNT(*)
            FROM clean_room.sv_partner_audience_overlap
            WHERE overlap_users_count < 50
               OR segment_name = 'SMALL_COHORT_VIP'
               OR partner_a_id = partner_b_id
            """
        ).fetchone()[0]
        assert leaked_small == 0

        # Ensure opt-out users are excluded from staging segments.
        opt_outs = conn_second.execute(
            "SELECT COUNT(*) FROM staging.stg_customer_segments WHERE consent_opt_in = FALSE"
        ).fetchone()[0]
        assert opt_outs == 0

        # Ensure raw PII email columns do not exist in the clean-room view.
        cols = [
            row[0]
            for row in conn_second.execute(
                "DESCRIBE clean_room.sv_partner_audience_overlap"
            ).fetchall()
        ]
        assert "user_email" not in cols
        assert "customer_email" not in cols
        assert "user_hash" not in cols
    finally:
        conn_second.close()


def test_hash_pii_email_normalizes_case_and_whitespace() -> None:
    h1 = hash_pii_email("  Alice@Example.COM ", salt="s1")
    h2 = hash_pii_email("alice@example.com", salt="s1")
    h3 = hash_pii_email("alice@example.com", salt="s2")
    assert h1 == h2
    assert h1 != h3
    assert len(h1) == 64
