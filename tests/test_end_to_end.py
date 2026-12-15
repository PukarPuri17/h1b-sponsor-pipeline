"""Run the whole pipeline (Excel -> Parquet -> DuckDB -> dbt) on a small workbook.

The real DOL files are too large to commit, so CI uses this test to prove that every
stage still fits together. The data-quality tests cover the real warehouse locally.
"""
import duckdb
import pandas as pd

from pipeline.extract import extract_file
from pipeline.load import load
from pipeline.transform import build
from tests.test_transform import COLUMNS, row


def test_pipeline_runs_end_to_end(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    xlsx = raw / "LCA_Disclosure_Data_FY2026_Q4.xlsx"
    pd.DataFrame(
        [row("I-1"), row("I-2", wage="45", unit="Hour"), row("I-3", status="Denied")],
        columns=COLUMNS,
    ).drop(columns=["FISCAL_YEAR", "FISCAL_QUARTER", "SOURCE_FILE"]).to_excel(xlsx, index=False)

    staging = tmp_path / "staging"
    extract_file(xlsx, staging_dir=staging)
    db = tmp_path / "h1b.duckdb"
    assert load(staging, db) == 3

    statuses = build(db)
    with duckdb.connect(str(db)) as con:
        counts = {t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
                  for t in ("stg_lca", "fct_h1b_certified", "mart_entry_level_sponsors")}
        wages = sorted(r[0] for r in con.execute("SELECT annual_wage FROM fct_h1b_certified").fetchall())

    assert counts == {"stg_lca": 3, "fct_h1b_certified": 2, "mart_entry_level_sponsors": 1}
    assert wages == [45 * 2080, 95000]
    assert set(statuses.values()) <= {"success", "pass"}  # every model built, every dbt test passed
