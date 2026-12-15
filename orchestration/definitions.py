"""Dagster orchestration: extract -> load -> dbt build, as software-defined assets.

    staged_parquet ──▶ raw/raw_lca ──▶ stg_lca ──▶ fct_h1b_certified ──▶ mart_entry_level_sponsors
     (extract)         (load)           └──────────── dbt models; every dbt test is an asset check ─────┘

Runs:
  * a sensor starts a run when a new or updated DOL workbook appears in data/raw/
  * a weekly schedule re-runs everything as a safety net (loads are incremental, so it is cheap)

Start the UI with:   dagster dev -m orchestration.definitions
One run from a shell: dagster job execute -m orchestration.definitions -j refresh_warehouse
"""

import os
import shutil
import sys
from pathlib import Path

from dagster import (AssetExecutionContext, AssetKey, AssetSelection, ConfigurableResource, Definitions,
                     MaterializeResult, RunRequest, ScheduleDefinition, SensorEvaluationContext, SkipReason,
                     asset, define_asset_job, sensor)
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets
from dbt.cli.main import dbtRunner

from pipeline.extract import FILE_PATTERN, RAW_DIR, STAGING_DIR, extract_file
from pipeline.load import DB_PATH, load
from pipeline.transform import DBT_DIR


class WarehousePaths(ConfigurableResource):
    """Where the pipeline reads and writes; tests point these at a temporary folder."""
    raw_dir: str = str(RAW_DIR)
    staging_dir: str = str(STAGING_DIR)
    db_path: str = str(DB_PATH)


def dol_workbooks(raw_dir: str) -> list[Path]:
    return sorted(p for p in Path(raw_dir).glob("*.xlsx") if FILE_PATTERN.search(p.name))


@asset(description="Each quarterly DOL workbook converted once to Parquet.")
def staged_parquet(context: AssetExecutionContext, paths: WarehousePaths) -> MaterializeResult:
    files = dol_workbooks(paths.raw_dir)
    if not files:
        raise FileNotFoundError(f"No LCA_Disclosure_Data_FY*_Q*.xlsx files in {paths.raw_dir}")
    staged = [extract_file(f, staging_dir=Path(paths.staging_dir)).name for f in files]
    return MaterializeResult(metadata={"files": len(staged), "staged": ", ".join(staged)})


@asset(key=AssetKey(["raw", "raw_lca"]), deps=[staged_parquet],
       description="Staged files loaded into DuckDB incrementally (new or changed files only).")
def raw_lca(context: AssetExecutionContext, paths: WarehousePaths) -> MaterializeResult:
    rows = load(Path(paths.staging_dir), Path(paths.db_path))
    return MaterializeResult(metadata={"rows": rows})


dbt_project = DbtProject(project_dir=DBT_DIR, profiles_dir=DBT_DIR)
DBT_EXE = shutil.which("dbt") or str(Path(sys.executable).parent / "dbt")


def _manifest_is_stale() -> bool:
    """True on a fresh checkout or after any dbt file changed since the project was last compiled."""
    if not dbt_project.manifest_path.exists():
        return True
    built = dbt_project.manifest_path.stat().st_mtime
    sources = [DBT_DIR / "dbt_project.yml", *DBT_DIR.glob("models/**/*"), *DBT_DIR.glob("macros/**/*"),
               *DBT_DIR.glob("tests/**/*")]
    return any(f.stat().st_mtime > built for f in sources if f.is_file())


if _manifest_is_stale():  # Dagster reads the compiled manifest (target/manifest.json) to know models and tests
    dbtRunner().invoke(["parse", "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR), "--quiet"])


@dbt_assets(manifest=dbt_project.manifest_path)
def h1b_dbt_models(context: AssetExecutionContext, dbt: DbtCliResource, paths: WarehousePaths):
    os.environ["H1B_DUCKDB_PATH"] = paths.db_path  # read by dbt/profiles.yml
    yield from dbt.cli(["build"], context=context).stream()


refresh_warehouse = define_asset_job("refresh_warehouse", selection=AssetSelection.all())

weekly_refresh = ScheduleDefinition(job=refresh_warehouse, cron_schedule="0 6 * * 1",
                                    execution_timezone="America/Chicago")


@sensor(job=refresh_warehouse, minimum_interval_seconds=3600)
def new_dol_file(context: SensorEvaluationContext):
    """Start a run when a workbook is added or replaced. The cursor is the newest mtime already handled."""
    raw_dir = os.environ.get("H1B_RAW_DIR", str(RAW_DIR))
    seen = float(context.cursor or 0)
    new = [p for p in dol_workbooks(raw_dir) if p.stat().st_mtime > seen]
    if not new:
        return SkipReason("no new DOL workbooks")
    newest = max(p.stat().st_mtime for p in new)
    context.update_cursor(str(newest))
    return RunRequest(run_key=f"dol-{newest}", tags={"files": ", ".join(p.name for p in new)})


defs = Definitions(
    assets=[staged_parquet, raw_lca, h1b_dbt_models],
    jobs=[refresh_warehouse],
    schedules=[weekly_refresh],
    sensors=[new_dol_file],
    resources={"paths": WarehousePaths(), "dbt": DbtCliResource(project_dir=dbt_project, dbt_executable=DBT_EXE)},
)
