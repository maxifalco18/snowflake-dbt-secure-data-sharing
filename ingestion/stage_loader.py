"""Idempotent stage loader and local DuckDB clean-room pipeline runner."""

from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass
from pathlib import Path

import duckdb

logger = logging.getLogger(__name__)

MIN_CLEAN_ROOM_GROUP_SIZE = 50


@dataclass(frozen=True, slots=True)
class LoadSummary:
    """Metrics returned after an idempotent ingestion + clean-room build."""

    raw_events_loaded: int
    dedup_events_count: int
    segments_count: int
    clean_room_cohorts_count: int
    suppressed_small_cohorts_count: int


def hash_pii_email(email: str, salt: str) -> str:
    """Normalize and deterministically hash an email address using SHA-256."""
    normalized = email.strip().lower()
    return hashlib.sha256(f"{salt}:{normalized}".encode()).hexdigest()


def run_local_pipeline(
    events_jsonl: Path,
    segments_csv: Path,
    *,
    db_path: Path | str = ":memory:",
    pii_salt: str = "demo-clean-room-salt",
    min_group_size: int = MIN_CLEAN_ROOM_GROUP_SIZE,
) -> tuple[duckdb.DuckDBPyConnection, LoadSummary]:
    """Execute ingestion, incremental deduplication, and k-anonymity clean-room mart.

    Mirrors the Snowflake + dbt pipeline locally on DuckDB so schema contracts,
    idempotent upserts, and Clean-Room thresholding can be verified offline.
    """
    if not events_jsonl.exists() or not segments_csv.exists():
        raise FileNotFoundError("Both events_jsonl and segments_csv must exist.")

    if min_group_size <= 0:
        raise ValueError("min_group_size must be a positive integer.")

    conn = duckdb.connect(str(db_path))
    conn.execute("CREATE SCHEMA IF NOT EXISTS raw;")
    conn.execute("CREATE SCHEMA IF NOT EXISTS staging;")
    conn.execute("CREATE SCHEMA IF NOT EXISTS analytics;")
    conn.execute("CREATE SCHEMA IF NOT EXISTS clean_room;")

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS raw.raw_partner_events (
            event_id VARCHAR PRIMARY KEY,
            partner_id VARCHAR NOT NULL,
            user_email VARCHAR NOT NULL,
            event_type VARCHAR NOT NULL,
            campaign_id VARCHAR NOT NULL,
            revenue_usd DOUBLE,
            event_ts_utc TIMESTAMP NOT NULL,
            source_file_name VARCHAR NOT NULL
        );
        """
    )

    # Idempotent stage load: insert only unseen event_ids (mirrors COPY INTO + MERGE).
    conn.execute(
        """
        INSERT INTO raw.raw_partner_events
        SELECT
            event_id,
            partner_id,
            user_email,
            event_type,
            campaign_id,
            revenue_usd,
            CAST(event_ts_utc AS TIMESTAMP),
            ?
        FROM read_json_auto(?)
        ON CONFLICT (event_id) DO NOTHING;
        """,
        [events_jsonl.name, str(events_jsonl)],
    )

    conn.execute(
        """
        CREATE OR REPLACE TABLE raw.raw_customer_segments AS
        SELECT
            partner_id,
            customer_email,
            segment_name,
            CAST(consent_opt_in AS BOOLEAN) AS consent_opt_in,
            CAST(updated_at_utc AS TIMESTAMP) AS updated_at_utc
        FROM read_csv_auto(?, header = true);
        """,
        [str(segments_csv)],
    )

    # Staging with deterministic SHA-256 PII hashing (mirrors dbt macro hash_pii).
    conn.execute(
        """
        CREATE OR REPLACE TABLE staging.stg_partner_events AS
        SELECT
            event_id,
            partner_id,
            sha256(concat(?, ':', lower(trim(user_email)))) AS user_hash,
            event_type,
            campaign_id,
            COALESCE(revenue_usd, 0.0) AS revenue_usd,
            event_ts_utc,
            DATE_TRUNC('day', event_ts_utc)::DATE AS event_date
        FROM raw.raw_partner_events;
        """,
        [pii_salt],
    )

    conn.execute(
        """
        CREATE OR REPLACE TABLE staging.stg_customer_segments AS
        SELECT
            partner_id,
            sha256(concat(?, ':', lower(trim(customer_email)))) AS user_hash,
            segment_name,
            consent_opt_in,
            updated_at_utc
        FROM (
            -- Latest record first, consent afterwards: an opt-out must win over an old opt-in
            SELECT *
            FROM raw.raw_customer_segments
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY partner_id, lower(trim(customer_email)), segment_name
                ORDER BY updated_at_utc DESC
            ) = 1
        )
        WHERE consent_opt_in = TRUE;
        """,
        [pii_salt],
    )

    # Incremental fact table simulation via MERGE (idempotent across re-runs).
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS analytics.fct_partner_events_incremental (
            event_id VARCHAR PRIMARY KEY,
            partner_id VARCHAR NOT NULL,
            user_hash VARCHAR NOT NULL,
            event_type VARCHAR NOT NULL,
            campaign_id VARCHAR NOT NULL,
            revenue_usd DOUBLE NOT NULL,
            event_ts_utc TIMESTAMP NOT NULL,
            event_date DATE NOT NULL
        );
        """
    )

    conn.execute(
        """
        MERGE INTO analytics.fct_partner_events_incremental AS tgt
        USING (
            SELECT *
            FROM staging.stg_partner_events
            WHERE event_ts_utc >= (
                SELECT COALESCE(MAX(event_ts_utc) - INTERVAL '3 days', TIMESTAMP '1970-01-01')
                FROM analytics.fct_partner_events_incremental
            )
        ) AS src
        ON tgt.event_id = src.event_id
        WHEN MATCHED THEN UPDATE SET
            revenue_usd = src.revenue_usd,
            event_ts_utc = src.event_ts_utc
        WHEN NOT MATCHED THEN INSERT (
            event_id, partner_id, user_hash, event_type,
            campaign_id, revenue_usd, event_ts_utc, event_date
        ) VALUES (
            src.event_id, src.partner_id, src.user_hash, src.event_type,
            src.campaign_id, src.revenue_usd, src.event_ts_utc, src.event_date
        );
        """
    )

    # Clean-room intersection across partners with k-anonymity threshold.
    conn.execute(
        """
        CREATE OR REPLACE TABLE analytics.int_clean_room_raw_cohorts AS
        SELECT
            a.partner_id AS partner_a_id,
            b.partner_id AS partner_b_id,
            b.segment_name,
            a.campaign_id,
            COUNT(DISTINCT a.user_hash) AS overlap_users_count,
            ROUND(SUM(a.revenue_usd), 2) AS total_conversion_revenue_usd
        FROM analytics.fct_partner_events_incremental a
        INNER JOIN staging.stg_customer_segments b
            ON a.user_hash = b.user_hash
           AND a.partner_id <> b.partner_id
        GROUP BY 1, 2, 3, 4;
        """
    )

    conn.execute(
        f"""
        CREATE OR REPLACE VIEW clean_room.sv_partner_audience_overlap AS
        SELECT
            partner_a_id,
            partner_b_id,
            segment_name,
            campaign_id,
            overlap_users_count,
            total_conversion_revenue_usd
        FROM analytics.int_clean_room_raw_cohorts
        WHERE overlap_users_count >= {int(min_group_size)};
        """
    )

    raw_events_loaded = conn.execute("SELECT COUNT(*) FROM raw.raw_partner_events").fetchone()[0]
    dedup_events_count = conn.execute(
        "SELECT COUNT(*) FROM analytics.fct_partner_events_incremental"
    ).fetchone()[0]
    segments_count = conn.execute("SELECT COUNT(*) FROM staging.stg_customer_segments").fetchone()[
        0
    ]
    clean_room_cohorts_count = conn.execute(
        "SELECT COUNT(*) FROM clean_room.sv_partner_audience_overlap"
    ).fetchone()[0]
    total_cohorts = conn.execute(
        "SELECT COUNT(*) FROM analytics.int_clean_room_raw_cohorts"
    ).fetchone()[0]

    summary = LoadSummary(
        raw_events_loaded=raw_events_loaded,
        dedup_events_count=dedup_events_count,
        segments_count=segments_count,
        clean_room_cohorts_count=clean_room_cohorts_count,
        suppressed_small_cohorts_count=total_cohorts - clean_room_cohorts_count,
    )
    logger.info("Local clean-room pipeline complete: %s", summary)
    return conn, summary
