"""Extract: convert each quarterly DOL LCA workbook in data/raw/ to Parquet.

Excel is slow to read (a quarterly file can take a minute or more), so each
workbook is converted once. Later steps read the Parquet files, which are typed,
compressed and fast. A workbook is skipped if its Parquet file is already newer.

Run with:  python -m pipeline.extract
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = ROOT / "data" / "raw"
STAGING_DIR = ROOT / "data" / "warehouse" / "staging"

# Matches e.g. LCA_Disclosure_Data_FY2026_Q4.xlsx
FILE_PATTERN = re.compile(r"LCA_Disclosure_Data_FY(?P<year>\d{4})_Q(?P<quarter>[1-4])\.xlsx$", re.IGNORECASE)


def parse_period(path: Path) -> tuple[int, int]:
    """Return (fiscal_year, quarter) from a DOL file name, or raise ValueError."""
    match = FILE_PATTERN.search(path.name)
    if not match:
        raise ValueError(f"Not a DOL LCA disclosure file name: {path.name}")
    return int(match["year"]), int(match["quarter"])


def extract_file(xlsx_path: Path, staging_dir: Path = STAGING_DIR, force: bool = False) -> Path:
    """Convert one workbook to Parquet and return the Parquet path."""
    fiscal_year, quarter = parse_period(xlsx_path)
    out_path = staging_dir / f"lca_fy{fiscal_year}_q{quarter}.parquet"

    if not force and out_path.exists() and out_path.stat().st_mtime >= xlsx_path.stat().st_mtime:
        print(f"skip  {xlsx_path.name} (already extracted)")
        return out_path

    print(f"read  {xlsx_path.name} ...", flush=True)
    # Read every column as text: DOL formats change between years, and typing
    # happens later in SQL where bad values can be counted instead of crashing.
    df = pd.read_excel(xlsx_path, dtype=str, engine="openpyxl")
    df.columns = [str(c).strip().upper() for c in df.columns]
    df["FISCAL_YEAR"] = fiscal_year
    df["FISCAL_QUARTER"] = quarter
    df["SOURCE_FILE"] = xlsx_path.name

    staging_dir.mkdir(parents=True, exist_ok=True)
    df.to_parquet(out_path, index=False)
    print(f"wrote {out_path.name}  ({len(df):,} rows, {len(df.columns)} columns)")
    return out_path


def main(argv: list[str]) -> int:
    force = "--force" in argv
    files = sorted(p for p in RAW_DIR.glob("*.xlsx") if FILE_PATTERN.search(p.name))
    if not files:
        print(f"No LCA_Disclosure_Data_FY*_Q*.xlsx files found in {RAW_DIR}")
        return 1
    for path in files:
        extract_file(path, force=force)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
