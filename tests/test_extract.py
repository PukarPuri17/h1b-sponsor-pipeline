from pathlib import Path

import pandas as pd
import pytest

from pipeline.extract import extract_file, parse_period


def test_parse_period_reads_year_and_quarter():
    assert parse_period(Path("LCA_Disclosure_Data_FY2026_Q4.xlsx")) == (2026, 4)


def test_parse_period_rejects_other_files():
    with pytest.raises(ValueError):
        parse_period(Path("LCA_Worksites_FY2026_Q4.xlsx"))


def test_extract_file_writes_parquet_with_period_columns(tmp_path):
    xlsx = tmp_path / "LCA_Disclosure_Data_FY2025_Q2.xlsx"
    pd.DataFrame({" case_number ": ["I-200-1"], "WAGE_RATE_OF_PAY_FROM": ["95000"]}).to_excel(xlsx, index=False)

    out = extract_file(xlsx, staging_dir=tmp_path / "staging")
    df = pd.read_parquet(out)

    assert out.name == "lca_fy2025_q2.parquet"
    assert list(df["CASE_NUMBER"]) == ["I-200-1"]          # names are trimmed and upper-cased
    assert df.loc[0, "WAGE_RATE_OF_PAY_FROM"] == "95000"    # values kept as text
    assert df.loc[0, "FISCAL_YEAR"] == 2025 and df.loc[0, "FISCAL_QUARTER"] == 2
