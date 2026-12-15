"""Run the Dagster job end to end on a temporary folder, and check the new-file sensor."""
import os

import duckdb
import pandas as pd
from dagster import DagsterInstance, SkipReason, build_sensor_context, materialize

from orchestration.definitions import defs, h1b_dbt_models, new_dol_file, raw_lca, staged_parquet, WarehousePaths
from tests.test_transform import COLUMNS, row


def workbook(raw, q, rows):
    raw.mkdir(exist_ok=True)
    path = raw / f"LCA_Disclosure_Data_FY2026_Q{q}.xlsx"
    pd.DataFrame(rows, columns=COLUMNS).drop(columns=["FISCAL_YEAR", "FISCAL_QUARTER", "SOURCE_FILE"]) \
        .to_excel(path, index=False)
    return path


def run_all(tmp_path):
    paths = WarehousePaths(raw_dir=str(tmp_path / "raw"), staging_dir=str(tmp_path / "staging"),
                           db_path=str(tmp_path / "h1b.duckdb"))
    result = materialize([staged_parquet, raw_lca, h1b_dbt_models],
                         resources={"paths": paths, "dbt": defs.resources["dbt"]})
    assert result.success
    return result


def test_job_builds_warehouse_and_runs_every_dbt_check(tmp_path):
    workbook(tmp_path / "raw", 4, [row("J-1"), row("J-2", wage="45", unit="Hour"), row("J-3", status="Denied")])
    result = run_all(tmp_path)

    checks = result.get_asset_check_evaluations()
    assert len(checks) >= 10 and all(c.passed for c in checks)
    materialized = {e.asset_key.to_user_string() for e in result.get_asset_materialization_events()}
    assert {"staged_parquet", "raw/raw_lca", "fct_h1b_certified", "mart_entry_level_sponsors"} <= materialized

    with duckdb.connect(str(tmp_path / "h1b.duckdb")) as con:
        assert con.execute("SELECT count(*) FROM fct_h1b_certified").fetchone()[0] == 2


def test_second_run_picks_up_only_the_new_quarter(tmp_path):
    workbook(tmp_path / "raw", 3, [row("K-1", decided="2026-05-01")])
    run_all(tmp_path)
    workbook(tmp_path / "raw", 4, [row("K-2")])
    run_all(tmp_path)
    with duckdb.connect(str(tmp_path / "h1b.duckdb")) as con:
        loads = con.execute("SELECT staged_file FROM load_log ORDER BY 1").fetchall()
        cases = con.execute("SELECT case_number FROM fct_h1b_certified ORDER BY 1").fetchall()
    assert loads == [("lca_fy2026_q3.parquet",), ("lca_fy2026_q4.parquet",)]
    assert cases == [("K-1",), ("K-2",)]


def test_sensor_fires_once_per_new_workbook(tmp_path, monkeypatch):
    monkeypatch.setenv("H1B_RAW_DIR", str(tmp_path / "raw"))
    (tmp_path / "raw").mkdir()
    with DagsterInstance.ephemeral() as instance:
        ctx = build_sensor_context(instance=instance)
        assert isinstance(new_dol_file(ctx), SkipReason)

        workbook(tmp_path / "raw", 4, [row("S-1")])
        first = new_dol_file(ctx)
        assert "LCA_Disclosure_Data_FY2026_Q4.xlsx" in first.tags["files"]

        ctx = build_sensor_context(instance=instance, cursor=ctx.cursor)
        assert isinstance(new_dol_file(ctx), SkipReason)  # same file is not run twice
