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


def _stage(path, cases, quarter=1, **extra):
    pd.DataFrame({"CASE_NUMBER": cases, "FISCAL_YEAR": [2026] * len(cases), "FISCAL_QUARTER": [quarter] * len(cases),
                  **{k: [v] * len(cases) for k, v in extra.items()}}).to_parquet(path)


def _log(db):
    with duckdb.connect(str(db)) as con:
        return dict(con.execute("SELECT staged_file, row_count FROM load_log").fetchall())


def test_second_run_loads_only_the_new_file(tmp_path):
    staging, db = tmp_path / "staging", tmp_path / "w.duckdb"
    staging.mkdir()
    _stage(staging / "lca_fy2026_q1.parquet", ["A", "B"])
    assert load(staging, db) == 2
    with duckdb.connect(str(db)) as con:
        first_loaded = con.execute("SELECT max(_loaded_at) FROM raw_lca").fetchone()[0]

    _stage(staging / "lca_fy2026_q2.parquet", ["C"], quarter=2)
    assert load(staging, db) == 3
    with duckdb.connect(str(db)) as con:
        # Q1's rows were not reloaded: they keep their original load time
        q1_loaded = con.execute("SELECT max(_loaded_at) FROM raw_lca WHERE fiscal_quarter = 1").fetchone()[0]
    assert q1_loaded == first_loaded
    assert _log(db) == {"lca_fy2026_q1.parquet": 2, "lca_fy2026_q2.parquet": 1}


def test_rerun_with_nothing_new_changes_nothing(tmp_path):
    staging, db = tmp_path / "staging", tmp_path / "w.duckdb"
    staging.mkdir()
    _stage(staging / "lca_fy2026_q1.parquet", ["A", "B"])
    load(staging, db)
    assert load(staging, db) == 2  # no duplicates


def test_a_changed_file_replaces_only_its_own_rows(tmp_path):
    staging, db = tmp_path / "staging", tmp_path / "w.duckdb"
    staging.mkdir()
    _stage(staging / "lca_fy2026_q1.parquet", ["A", "B"])
    _stage(staging / "lca_fy2026_q2.parquet", ["C"], quarter=2)
    load(staging, db)

    _stage(staging / "lca_fy2026_q1.parquet", ["A", "B", "D"])  # DOL republished Q1 with one more row
    assert load(staging, db) == 4
    with duckdb.connect(str(db)) as con:
        cases = [r[0] for r in con.execute("SELECT case_number FROM raw_lca ORDER BY 1").fetchall()]
    assert cases == ["A", "B", "C", "D"]


def test_a_new_column_in_a_later_file_is_added(tmp_path):
    staging, db = tmp_path / "staging", tmp_path / "w.duckdb"
    staging.mkdir()
    _stage(staging / "lca_fy2026_q1.parquet", ["A"])
    load(staging, db)
    _stage(staging / "lca_fy2026_q2.parquet", ["B"], quarter=2, NEW_COLUMN="y")
    load(staging, db)
    with duckdb.connect(str(db)) as con:
        rows = con.execute("SELECT case_number, new_column FROM raw_lca ORDER BY 1").fetchall()
    assert rows == [("A", None), ("B", "y")]


def test_full_refresh_rebuilds_from_scratch(tmp_path):
    staging, db = tmp_path / "staging", tmp_path / "w.duckdb"
    staging.mkdir()
    _stage(staging / "lca_fy2026_q1.parquet", ["A"])
    _stage(staging / "lca_fy2026_q2.parquet", ["B"], quarter=2)
    load(staging, db)
    (staging / "lca_fy2026_q2.parquet").unlink()
    assert load(staging, db) == 2               # incremental keeps rows of a file that disappeared
    assert load(staging, db, full_refresh=True) == 1
