"""Parse the project with dbt and check it lines up with the Snowflake scripts."""

from __future__ import annotations

import json
import re
import shutil
from pathlib import Path

import pytest

pytest.importorskip("dbt.adapters.snowflake", reason="needs the 'snowflake' extra")

ROOT = Path(__file__).resolve().parent.parent


def test_models_land_where_the_snowflake_scripts_expect_them(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dbt.cli.main import dbtRunner

    # dbt parse does not connect to Snowflake, but the profile needs values.
    for name in ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD"):
        monkeypatch.setenv(name, "not-used")
    monkeypatch.setenv("CLEAN_ROOM_PII_SALT", "not-used")
    monkeypatch.setenv("DBT_SEND_ANONYMOUS_USAGE_STATS", "false")

    project = tmp_path / "dbt_project"
    shutil.copytree(ROOT / "dbt_project", project, ignore=shutil.ignore_patterns("target", "logs"))
    shutil.copy(project / "profiles.yml.example", project / "profiles.yml")
    result = dbtRunner().invoke(
        ["parse", "--project-dir", str(project), "--profiles-dir", str(project)]
    )
    assert result.success, result.exception

    manifest = json.loads((project / "target" / "manifest.json").read_text(encoding="utf-8"))
    built = {
        f"{node['database']}.{node['schema']}.{node['name']}".upper()
        for node in manifest["nodes"].values()
        if node["resource_type"] == "model"
    }
    scripts = "".join(
        (ROOT / "snowflake" / name).read_text(encoding="utf-8")
        for name in ("03_secure_sharing_clean_room.sql", "04_attach_policies.sql")
    )
    used = set(re.findall(r"PARTNER_COLLAB_DB\.ANALYTICS\.(?:MART|FCT)_\w+", scripts))
    assert used
    assert used <= built
