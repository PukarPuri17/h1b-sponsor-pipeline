"""Load: combine every staged Parquet file into one DuckDB table, raw_lca.

DOL adds, renames and drops columns between fiscal years, so files are combined
by column name (union_by_name): a column missing from one year becomes NULL
instead of shifting the data out of place.

Run with:  python -m pipeline.load
"""
from __future__ import annotations

import sys
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
STAGING_DIR = ROOT / "data" / "warehouse" / "staging"
DB_PATH = ROOT / "data" / "warehouse" / "h1b.duckdb"


def load(staging_dir: Path = STAGING_DIR, db_path: Path = DB_PATH) -> int:
    """Rebuild raw_lca from all staged Parquet files and return its row count."""
    files = sorted(staging_dir.glob("lca_fy*_q*.parquet"))
    if not files:
        raise FileNotFoundError(f"No staged Parquet files in {staging_dir}; run pipeline.extract first")

    db_path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(db_path)) as con:
        con.execute(
            "CREATE OR REPLACE TABLE raw_lca AS "
            "SELECT * FROM read_parquet(?, union_by_name = true)",
            [[str(f) for f in files]],
        )
        rows = con.execute("SELECT count(*) FROM raw_lca").fetchone()[0]
        by_period = con.execute(
            "SELECT fiscal_year, fiscal_quarter, count(*) FROM raw_lca GROUP BY ALL ORDER BY ALL"
        ).fetchall()

    for year, quarter, n in by_period:
        print(f"FY{year} Q{quarter}: {n:,} rows")
    print(f"raw_lca: {rows:,} rows from {len(files)} file(s) -> {db_path.name}")
    return rows


def main() -> int:
    load()
    return 0


if __name__ == "__main__":
    sys.exit(main())
