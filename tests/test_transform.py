"""Run the real dbt project against small hand-made quarterly files with known tricky rows.

Each test builds its own DuckDB file through pipeline.load and pipeline.transform, the same
path production uses, so the incremental behavior is tested end to end."""
import duckdb
import pandas as pd
import pytest

from pipeline.load import load
from pipeline.transform import build

COLUMNS = [
    "CASE_NUMBER", "CASE_STATUS", "VISA_CLASS", "RECEIVED_DATE", "DECISION_DATE", "EMPLOYER_NAME",
    "EMPLOYER_STATE", "JOB_TITLE", "SOC_CODE", "SOC_TITLE", "FULL_TIME_POSITION", "WORKSITE_CITY",
    "WORKSITE_STATE", "WAGE_RATE_OF_PAY_FROM", "WAGE_UNIT_OF_PAY", "PREVAILING_WAGE", "PW_UNIT_OF_PAY",
    "PW_WAGE_LEVEL", "TOTAL_WORKER_POSITIONS", "FISCAL_YEAR", "FISCAL_QUARTER", "SOURCE_FILE",
]


def row(case, status="Certified", visa="H-1B", decided="2026-08-01", employer="Acme, Inc.",
        soc="15-1252.00", full_time="Y", state="MN", wage="95000", unit="Year", level="I", fy=2026, q=4):
    return [case, status, visa, "2026-07-01", decided, employer, "MN", "Software Engineer", soc,
            "Software Developers", full_time, "Minneapolis", state, wage, unit, "90000", "Year",
            level, "1", fy, q, f"LCA_Disclosure_Data_FY{fy}_Q{q}.xlsx"]


def stage(staging, rows, fy=2026, q=4):
    """Write one quarterly staged file, as pipeline.extract would (every row tagged with its quarter)."""
    staging.mkdir(exist_ok=True)
    df = pd.DataFrame(rows, columns=COLUMNS).assign(FISCAL_YEAR=fy, FISCAL_QUARTER=q,
                                                   SOURCE_FILE=f"LCA_Disclosure_Data_FY{fy}_Q{q}.xlsx")
    df.to_parquet(staging / f"lca_fy{fy}_q{q}.parquet")


def run(tmp_path, full_refresh=False):
    db = tmp_path / "h1b.duckdb"
    load(tmp_path / "staging", db)
    build(db, full_refresh=full_refresh)
    return duckdb.connect(str(db))


def fact(con):
    return dict(con.execute("SELECT case_number, fiscal_quarter FROM fct_h1b_certified").fetchall())


@pytest.fixture
def con(tmp_path):
    stage(tmp_path / "staging", [
        row("I-1"),                                                  # normal entry-level SWE
        row("I-2", employer="ACME INC", wage="$110,000.00"),         # same company, other spelling; $ and commas
        row("I-3", wage="50", unit="Hour"),                          # hourly -> 104,000 a year
        row("I-4", status="Denied"),                                 # not certified
        row("I-5", visa="E-3 Australian"),                           # not H-1B
        row("I-6", level="II"),                                      # not entry level
        row("I-7", full_time="N"),                                   # part time
        row("I-8", soc="15-1253.00", employer="Beta LLC", state="TX"),  # QA role
        row("I-9", decided="2026-08-20"),                            # also filed in Q2, see below
    ])
    stage(tmp_path / "staging", [row("I-9", decided="2026-01-10")], q=2)  # same case, older decision
    c = run(tmp_path)
    yield c
    c.close()


def test_fact_keeps_only_certified_h1b_once_per_case(con):
    assert sorted(fact(con)) == ["I-1", "I-2", "I-3", "I-6", "I-7", "I-8", "I-9"]
    assert fact(con)["I-9"] == 4  # the latest decision wins


def test_wages_are_cleaned_and_annualized(con):
    wages = dict(con.execute("SELECT case_number, annual_wage FROM fct_h1b_certified").fetchall())
    assert wages["I-2"] == 110000
    assert wages["I-3"] == 50 * 2080


def test_employer_spellings_share_one_key(con):
    keys = {r[0] for r in con.execute(
        "SELECT employer_key FROM stg_lca WHERE case_number IN ('I-1', 'I-2')").fetchall()}
    assert keys == {"ACME"}


def test_mart_counts_entry_level_full_time_tech_only(con):
    mart = con.execute(
        "SELECT employer_key, job_family, worksite_state, certified_filings "
        "FROM mart_entry_level_sponsors ORDER BY 1").fetchall()
    # Acme MN software: I-1, I-2, I-3, I-9 (I-6 is Level II, I-7 is part time)
    assert mart == [("ACME", "Software developer", "MN", 4), ("BETA", "QA / test", "TX", 1)]


def test_new_quarter_adds_cases_and_updates_changed_ones(tmp_path):
    stage(tmp_path / "staging", [row("A-1", decided="2026-02-01"), row("A-2", decided="2026-02-01")], q=2)
    run(tmp_path).close()
    # Q3 brings a new case and a later decision for A-1
    stage(tmp_path / "staging", [row("A-1", decided="2026-05-01", wage="99000"), row("A-3")], q=3)
    con = run(tmp_path)
    assert fact(con) == {"A-1": 3, "A-2": 2, "A-3": 3}
    assert con.execute("SELECT annual_wage FROM fct_h1b_certified WHERE case_number = 'A-1'").fetchone()[0] == 99000
    con.close()


def test_backfilling_an_older_quarter_does_not_overwrite_newer_decisions(tmp_path):
    stage(tmp_path / "staging", [row("B-1", decided="2026-08-01")], q=4)
    run(tmp_path).close()
    stage(tmp_path / "staging", [row("B-1", decided="2026-01-01"), row("B-2", decided="2026-01-01")], q=1)
    con = run(tmp_path)
    assert fact(con) == {"B-1": 4, "B-2": 1}
    con.close()


def test_incremental_run_matches_a_full_rebuild(tmp_path):
    stage(tmp_path / "staging", [row("C-1", decided="2026-02-01"), row("C-2", status="Withdrawn")], q=2)
    run(tmp_path).close()
    stage(tmp_path / "staging", [row("C-1", decided="2026-05-01"), row("C-3", level="II")], q=3)
    con = run(tmp_path)
    incremental = con.execute("SELECT * EXCLUDE (_processed_watermark) FROM fct_h1b_certified ORDER BY 1").fetchall()
    con.close()
    con = run(tmp_path, full_refresh=True)
    rebuilt = con.execute("SELECT * EXCLUDE (_processed_watermark) FROM fct_h1b_certified ORDER BY 1").fetchall()
    con.close()
    assert incremental == rebuilt


def test_failing_data_test_stops_the_build(tmp_path):
    stage(tmp_path / "staging", [row("D-1", decided="")])  # certified case with no decision date
    with pytest.raises(RuntimeError, match="not_null_fct_h1b_certified_decision_date"):
        run(tmp_path)
