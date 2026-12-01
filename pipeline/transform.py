"""Transform: run the SQL models in models/ in file-name order.

Each file NN_name.sql holds one SELECT and becomes a table called name.
Keeping the logic in plain SQL files makes each step easy to read and review,
the same idea tools like dbt are built on.

Run with:  python -m pipeline.transform
"""
from __future__ import annotations

import sys
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
MODELS_DIR = ROOT / "models"
DB_PATH = ROOT / "data" / "warehouse" / "h1b.duckdb"


def model_name(path: Path) -> str:
    """01_stg_lca.sql -> stg_lca"""
    return path.stem.split("_", 1)[1]


def run_models(con: duckdb.DuckDBPyConnection, models_dir: Path = MODELS_DIR) -> dict[str, int]:
    """Build every model as a table; return row counts by table name."""
    counts: dict[str, int] = {}
    for path in sorted(models_dir.glob("[0-9][0-9]_*.sql")):
        name = model_name(path)
        con.execute(f"CREATE OR REPLACE TABLE {name} AS {path.read_text(encoding='utf-8')}")
        counts[name] = con.execute(f"SELECT count(*) FROM {name}").fetchone()[0]
        print(f"{name}: {counts[name]:,} rows")
    return counts


def main() -> int:
    with duckdb.connect(str(DB_PATH)) as con:
        run_models(con)
    return 0


if __name__ == "__main__":
    sys.exit(main())
