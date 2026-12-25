"""Run dbt in-process and report which nodes failed."""

from pathlib import Path

from dbt.cli.main import dbtRunner

DBT_DIR = Path(__file__).parents[2] / "dbt"
MANIFEST = DBT_DIR / "target" / "manifest.json"


def dbt(*args: str) -> list[str]:
    """Names of the tests that failed. Raises when anything errored: a broken test must never count as an alarm."""
    result = dbtRunner().invoke(
        [*args, "--log-level", "none", "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR)]
    )
    if result.exception:
        raise result.exception
    results = getattr(result.result, "results", [])
    errors = [f"{r.node.name}: {r.message}" for r in results if r.status == "error"]
    if errors:
        raise RuntimeError("dbt errors: " + "; ".join(errors))
    return [r.node.name for r in results if r.status == "fail"]


def fresh_manifest() -> Path:
    dbt("parse")
    return MANIFEST
