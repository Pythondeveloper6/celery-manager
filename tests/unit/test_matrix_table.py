"""docs/stability.md's tested-combinations table is generated from the CI file."""
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "build_matrix_table.py"


def test_stability_matrix_table_is_current():
    result = subprocess.run([sys.executable, str(SCRIPT), "--check"], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stdout + result.stderr


def test_matrix_lists_prefork_on_every_server_engine():
    page = (ROOT / "docs" / "stability.md").read_text(encoding="utf-8")
    for engine in ("PostgreSQL", "MySQL", "SQL Server"):
        assert any(line.startswith("| prefork") and engine in line for line in page.splitlines()), engine


def test_ci_workflow_parses_and_runs_e2e_on_each_server_engine():
    yaml = pytest.importorskip("yaml")
    jobs = yaml.safe_load((ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8"))["jobs"]
    job = jobs["e2e-database"]
    assert job["strategy"]["matrix"]["db"] == ["postgres", "mysql", "mssql"]
    assert job["env"]["CM_E2E_POOL"] == "prefork" and "CM_E2E_DB_URL" in job["env"]
