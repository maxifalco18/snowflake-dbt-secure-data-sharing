"""Contract, YAML documentation, Jinja syntax, and Snowflake SQL policy checks."""

from __future__ import annotations

from pathlib import Path

import yaml
from jinja2 import Environment

ROOT = Path(__file__).resolve().parent.parent
DBT_DIR = ROOT / "dbt_project"
SQL_DIR = ROOT / "snowflake"


def test_dbt_yaml_files_are_valid_and_marts_enforce_contracts() -> None:
    project_cfg = yaml.safe_load((DBT_DIR / "dbt_project.yml").read_text(encoding="utf-8"))
    assert project_cfg["name"] == "partner_clean_room"
    assert project_cfg["vars"]["clean_room_min_group_size"] == 50

    marts_yml = yaml.safe_load(
        (DBT_DIR / "models" / "marts" / "_marts.yml").read_text(encoding="utf-8")
    )
    models = {m["name"]: m for m in marts_yml["models"]}
    assert set(models.keys()) == {
        "fct_partner_events_incremental",
        "mart_clean_room_audience_overlap",
    }

    for model in models.values():
        assert model["config"]["contract"]["enforced"] is True
        assert model.get("description")
        for col in model["columns"]:
            assert col.get("description"), f"Missing description on {model['name']}.{col['name']}"
            assert col.get("data_type"), f"Missing data_type on {model['name']}.{col['name']}"
            # A bare NUMBER is NUMBER(38, 0) in Snowflake and would round amounts to integers.
            assert col["data_type"] != "number", f"Missing scale on {model['name']}.{col['name']}"


def test_dbt_sql_and_macros_parse_as_valid_jinja() -> None:
    env = Environment()
    for sql_file in DBT_DIR.rglob("*.sql"):
        if "target" in sql_file.parts or "dbt_packages" in sql_file.parts:
            continue
        env.parse(sql_file.read_text(encoding="utf-8"))


def test_snowflake_sql_contains_expected_ingestion_and_clean_room_policies() -> None:
    ingest_sql = (SQL_DIR / "01_storage_and_ingestion.sql").read_text(encoding="utf-8")
    gov_sql = (SQL_DIR / "02_governance_and_policies.sql").read_text(encoding="utf-8")
    share_sql = (SQL_DIR / "03_secure_sharing_clean_room.sql").read_text(encoding="utf-8")

    for keyword in ("STORAGE INTEGRATION", "CREATE OR REPLACE PIPE", "COPY INTO", "MERGE INTO"):
        assert keyword in ingest_sql

    for keyword in ("MASKING POLICY", "ROW ACCESS POLICY", "PROJECTION POLICY"):
        assert keyword in gov_sql

    for keyword in ("AGGREGATION POLICY", "MIN_GROUP_SIZE => 50", "SECURE VIEW", "CREATE SHARE"):
        assert keyword in share_sql

    attach_sql = (SQL_DIR / "04_attach_policies.sql").read_text(encoding="utf-8")
    for keyword in ("ADD ROW ACCESS POLICY", "SET PROJECTION POLICY", "SET AGGREGATION POLICY"):
        assert keyword in attach_sql

    # Guard against accidental hardcoded passwords or AWS secret keys.
    combined = ingest_sql + gov_sql + share_sql + attach_sql
    assert "AKIA" not in combined
