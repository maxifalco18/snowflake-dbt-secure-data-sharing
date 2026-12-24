"""Run the SQL of the dbt models on DuckDB.

The models are rendered with Jinja and translated from the Snowflake dialect with sqlglot,
so these tests exercise the files in ``dbt_project/models`` and not a copy of their logic.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path

import duckdb
import pytest
import sqlglot
from jinja2 import Environment

DBT_DIR = Path(__file__).resolve().parent.parent / "dbt_project"
MACROS = "".join(
    (DBT_DIR / "macros" / name).read_text(encoding="utf-8")
    for name in ("audit_columns.sql", "pii_hashing.sql")
)
DBT_VARS = {"clean_room_min_group_size": 50, "incremental_lookback_days": 3}

STG_EVENTS = "staging/stg_partner_events.sql"
STG_SEGMENTS = "staging/stg_customer_segments.sql"
FACT = "marts/fct_partner_events_incremental.sql"
OVERLAP = "intermediate/int_partner_overlap_enriched.sql"
MART = "marts/mart_clean_room_audience_overlap.sql"


def render(model: str, *, incremental: bool = False) -> str:
    source = MACROS + (DBT_DIR / "models" / model).read_text(encoding="utf-8")
    snowflake_sql = (
        Environment()
        .from_string(source)
        .render(
            ref=lambda name: name,
            source=lambda _schema, table: table,
            var=DBT_VARS.__getitem__,
            env_var=lambda _name: "test-salt",
            config=lambda **_: "",
            is_incremental=lambda: incremental,
            this="fct_partner_events_incremental",
            invocation_id="test",
        )
    )
    sql = sqlglot.transpile(snowflake_sql, read="snowflake", write="duckdb")[0]
    # Snowflake's payload:key::varchar returns plain text; DuckDB needs ->> for that.
    return sql.replace(" -> ", " ->> ")


@pytest.fixture
def conn() -> Iterator[duckdb.DuckDBPyConnection]:
    with duckdb.connect() as db:
        db.execute(
            "CREATE TABLE raw_partner_events "
            "(event_id VARCHAR, partner_id VARCHAR, raw_payload JSON, ingested_at_utc TIMESTAMP)"
        )
        db.execute(
            "CREATE TABLE raw_customer_segments "
            "(partner_id VARCHAR, customer_email VARCHAR, segment_name VARCHAR, "
            "consent_opt_in BOOLEAN, updated_at_utc TIMESTAMP, ingested_at_utc TIMESTAMP)"
        )
        yield db


def add_event(
    db: duckdb.DuckDBPyConnection,
    event_id: str,
    email: str,
    *,
    partner: str = "PARTNER_ALPHA",
    ts: str = "2026-12-01 10:00:00",
    revenue: float | None = 10.55,
    ingested: str = "2026-12-01 11:00:00",
) -> None:
    payload = {
        "user_email": email,
        "event_type": "conversion",
        "campaign_id": "CMP",
        "revenue_usd": revenue,
        "event_ts_utc": ts,
    }
    db.execute(
        "INSERT INTO raw_partner_events VALUES (?, ?, ?, ?)",
        [event_id, partner, json.dumps(payload), ingested],
    )


def add_segment(
    db: duckdb.DuckDBPyConnection,
    email: str,
    *,
    consent: bool = True,
    partner: str = "PARTNER_BETA",
    updated: str = "2026-11-01",
) -> None:
    db.execute(
        "INSERT INTO raw_customer_segments VALUES (?, ?, 'HIGH_VALUE', ?, ?, ?)",
        [partner, email, consent, updated, updated],
    )


def build(db: duckdb.DuckDBPyConnection) -> None:
    for model in (STG_EVENTS, STG_SEGMENTS, FACT, OVERLAP, MART):
        db.execute(f"CREATE OR REPLACE TABLE {Path(model).stem} AS {render(model)}")


def count(db: duckdb.DuckDBPyConnection, table: str) -> int:
    return db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


def test_opt_out_wins_over_an_older_opt_in(conn: duckdb.DuckDBPyConnection) -> None:
    add_segment(conn, "ana@x.test", consent=True, updated="2026-11-01")
    add_segment(conn, "ana@x.test", consent=False, updated="2026-11-20")
    add_segment(conn, "leo@x.test", consent=False, updated="2026-11-01")
    add_segment(conn, "leo@x.test", consent=True, updated="2026-11-20")
    build(conn)

    rows = conn.execute("SELECT updated_at_utc::DATE::VARCHAR FROM stg_customer_segments")
    assert rows.fetchall() == [("2026-11-20",)]  # only leo, who opted back in


def test_redelivered_event_is_kept_once_with_its_latest_version(
    conn: duckdb.DuckDBPyConnection,
) -> None:
    add_event(conn, "E1", "ana@x.test", revenue=10.55, ingested="2026-12-01 11:00:00")
    add_event(conn, "E1", "ana@x.test", revenue=20.75, ingested="2026-12-01 12:00:00")
    build(conn)

    rows = conn.execute("SELECT event_id, revenue_usd::DOUBLE FROM stg_partner_events").fetchall()
    assert rows == [("E1", 20.75)]


def test_hashes_match_across_partners_regardless_of_email_format(
    conn: duckdb.DuckDBPyConnection,
) -> None:
    add_event(conn, "E1", "  Ana@X.test ")
    add_segment(conn, "ana@x.test")
    build(conn)
    assert count(conn, "int_partner_overlap_enriched") == 1


@pytest.mark.parametrize(("users", "cohorts"), [(49, 0), (50, 1)])
def test_only_cohorts_of_at_least_50_users_are_published(
    conn: duckdb.DuckDBPyConnection, users: int, cohorts: int
) -> None:
    for i in range(users):
        add_event(conn, f"E{i}", f"user{i}@x.test")
        add_segment(conn, f"user{i}@x.test")
    # More events from the same user must not help a cohort reach the threshold.
    add_event(conn, "EXTRA", "user0@x.test")
    build(conn)
    assert count(conn, "mart_clean_room_audience_overlap") == cohorts


def test_partner_is_never_matched_with_itself(conn: duckdb.DuckDBPyConnection) -> None:
    add_event(conn, "E1", "ana@x.test", partner="PARTNER_BETA")
    add_segment(conn, "ana@x.test", partner="PARTNER_BETA")
    build(conn)
    assert count(conn, "int_partner_overlap_enriched") == 0


def test_incremental_run_reads_only_the_lookback_window(conn: duckdb.DuckDBPyConnection) -> None:
    add_event(conn, "E1", "ana@x.test", ts="2026-12-10 10:00:00")
    build(conn)
    add_event(conn, "LATE", "leo@x.test", ts="2026-12-08 10:00:00")
    add_event(conn, "TOO_LATE", "eva@x.test", ts="2026-12-01 10:00:00")
    conn.execute(f"CREATE OR REPLACE TABLE stg_partner_events AS {render(STG_EVENTS)}")

    rows = conn.execute(render(FACT, incremental=True)).fetchall()
    assert {row[0] for row in rows} == {"E1", "LATE"}
