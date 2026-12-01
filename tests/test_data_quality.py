"""Data-quality checks on the real warehouse. Skipped when it hasn't been built yet."""
from pathlib import Path

import duckdb
import pytest

DB = Path(__file__).resolve().parent.parent / "data" / "warehouse" / "h1b.duckdb"
pytestmark = pytest.mark.skipif(not DB.exists(), reason="warehouse not built; run the pipeline first")


@pytest.fixture(scope="module")
def con():
    c = duckdb.connect(str(DB), read_only=True)
    yield c
    c.close()


def scalar(con, sql):
    return con.execute(sql).fetchone()[0]


def test_fact_has_one_row_per_case(con):
    assert scalar(con, "SELECT count(*) - count(DISTINCT case_number) FROM fct_h1b_certified") == 0


def test_fact_has_no_missing_keys_or_dates(con):
    assert scalar(con, "SELECT count(*) FROM fct_h1b_certified "
                       "WHERE case_number IS NULL OR employer_key = '' OR decision_date IS NULL") == 0


def test_almost_every_wage_converts_to_yearly(con):
    missing = scalar(con, "SELECT avg((annual_wage IS NULL)::INT) FROM fct_h1b_certified")
    assert missing < 0.001


def test_mart_wages_are_in_a_sane_range(con):
    low, high = con.execute(
        "SELECT min(median_annual_wage), max(median_annual_wage) FROM mart_entry_level_sponsors").fetchone()
    assert 20_000 <= low and high <= 1_000_000


def test_mart_is_not_empty_for_core_job_families(con):
    families = {r[0] for r in con.execute("SELECT DISTINCT job_family FROM mart_entry_level_sponsors").fetchall()}
    assert {"Software developer", "Data scientist", "QA / test"} <= families
