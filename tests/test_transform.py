"""Run the real SQL models against a small hand-made raw_lca with known tricky rows."""
import duckdb
import pandas as pd
import pytest

from pipeline.transform import model_name, run_models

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


@pytest.fixture
def con():
    rows = [
        row("I-1"),                                                  # normal entry-level SWE
        row("I-2", employer="ACME INC", wage="$110,000.00"),         # same company, other spelling; $ and commas
        row("I-3", wage="50", unit="Hour"),                          # hourly -> 104,000 a year
        row("I-4", status="Denied"),                                 # not certified
        row("I-5", visa="E-3 Australian"),                           # not H-1B
        row("I-6", level="II"),                                      # not entry level
        row("I-7", full_time="N"),                                   # part time
        row("I-8", soc="15-1253.00", employer="Beta LLC", state="TX"),  # QA role
        row("I-9", decided="2026-01-10", fy=2026, q=2),              # same case filed in two quarters:
        row("I-9", decided="2026-08-20", fy=2026, q=4),              #   keep only the latest decision
    ]
    c = duckdb.connect()
    c.register("raw_df", pd.DataFrame(rows, columns=COLUMNS))
    c.execute("CREATE TABLE raw_lca AS SELECT * FROM raw_df")
    run_models(c)
    yield c
    c.close()


def test_model_name_strips_order_prefix(tmp_path):
    assert model_name(tmp_path / "02_fct_h1b_certified.sql") == "fct_h1b_certified"


def test_fact_keeps_only_certified_h1b_once_per_case(con):
    cases = [r[0] for r in con.execute("SELECT case_number FROM fct_h1b_certified ORDER BY 1").fetchall()]
    assert cases == ["I-1", "I-2", "I-3", "I-6", "I-7", "I-8", "I-9"]
    assert con.execute("SELECT fiscal_quarter FROM fct_h1b_certified WHERE case_number = 'I-9'").fetchone()[0] == 4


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
