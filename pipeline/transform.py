"""Transform: run the dbt project in dbt/ (models plus their data tests) against the warehouse.

`dbt build` creates stg_lca (view), fct_h1b_certified (incremental) and
mart_entry_level_sponsors (table), running each model's tests right after it, so a
failed test stops the models that depend on it.

Run with:  python -m pipeline.transform                  (incremental)
           python -m pipeline.transform --full-refresh   (rebuild the fact table from scratch)
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

from dbt.cli.main import dbtRunner

ROOT = Path(__file__).resolve().parent.parent
DBT_DIR = ROOT / "dbt"
DB_PATH = ROOT / "data" / "warehouse" / "h1b.duckdb"


def build(db_path: Path = DB_PATH, full_refresh: bool = False) -> dict[str, str]:
    """Run `dbt build` on db_path; return {node name: status}. Raises if any model or test fails."""
    os.environ["H1B_DUCKDB_PATH"] = str(db_path)  # read by dbt/profiles.yml
    args = ["build", "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR), "--quiet"]
    if full_refresh:
        args.append("--full-refresh")
    result = dbtRunner().invoke(args)
    statuses = {r.node.name: str(r.status) for r in (result.result or [])}
    if not result.success:
        failed = [name for name, status in statuses.items() if status in ("error", "fail")]
        raise RuntimeError(f"dbt build failed: {failed or result.exception}")
    return statuses


def main(argv: list[str]) -> int:
    for name, status in build(full_refresh="--full-refresh" in argv).items():
        print(f"{status:7} {name}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
