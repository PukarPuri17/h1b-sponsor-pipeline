import duckdb
import pandas as pd
import pytest

from pipeline.load import load


def test_load_combines_quarters_with_different_columns(tmp_path):
    staging = tmp_path / "staging"
    staging.mkdir()
    # FY2025 has a column that FY2026 dropped; the union must line up by name
    pd.DataFrame({"CASE_NUMBER": ["A"], "OLD_COLUMN": ["x"], "FISCAL_YEAR": [2025], "FISCAL_QUARTER": [4]}) \
        .to_parquet(staging / "lca_fy2025_q4.parquet")
    pd.DataFrame({"CASE_NUMBER": ["B", "C"], "FISCAL_YEAR": [2026, 2026], "FISCAL_QUARTER": [1, 1]}) \
        .to_parquet(staging / "lca_fy2026_q1.parquet")

    db = tmp_path / "test.duckdb"
    assert load(staging, db) == 3

    with duckdb.connect(str(db)) as con:
        rows = con.execute("SELECT case_number, old_column FROM raw_lca ORDER BY case_number").fetchall()
    assert rows == [("A", "x"), ("B", None), ("C", None)]


def test_load_without_staged_files_fails_clearly(tmp_path):
    with pytest.raises(FileNotFoundError):
        load(tmp_path, tmp_path / "test.duckdb")
