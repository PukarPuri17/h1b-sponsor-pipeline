"""Load: add staged Parquet files to the DuckDB table raw_lca, incrementally.

Each staged file is fingerprinted (SHA-256) and recorded in load_log. A run loads
only files that are new or whose contents changed; unchanged files are skipped,
so adding one new quarter does not reload the whole history. A changed file
replaces its own rows (tracked by the _staged_file column) in one transaction.

DOL adds, renames and drops columns between fiscal years, so rows are inserted by
column name: a column that appears in a newer file is added to raw_lca, and older
rows get NULL there instead of the data shifting out of place.

Run with:  python -m pipeline.load            (incremental)
           python -m pipeline.load --full     (drop raw_lca and reload every file)
"""
from __future__ import annotations

import hashlib
import sys
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
STAGING_DIR = ROOT / "data" / "warehouse" / "staging"
DB_PATH = ROOT / "data" / "warehouse" / "h1b.duckdb"

LOG_DDL = """
CREATE TABLE IF NOT EXISTS load_log (
    staged_file VARCHAR PRIMARY KEY,
    sha256      VARCHAR NOT NULL,
    row_count   BIGINT  NOT NULL,
    loaded_at   TIMESTAMP NOT NULL
)"""


def fingerprint(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _table_exists(con: duckdb.DuckDBPyConnection, name: str) -> bool:
    return con.execute("SELECT count(*) FROM information_schema.tables WHERE table_name = ?", [name]).fetchone()[0] > 0


def _insert_file(con: duckdb.DuckDBPyConnection, path: Path) -> int:
    """Insert one Parquet file into raw_lca, adding any columns raw_lca does not have yet."""
    select = "SELECT *, ? AS _staged_file, current_timestamp::TIMESTAMP AS _loaded_at FROM read_parquet(?)"
    if not _table_exists(con, "raw_lca"):
        con.execute(f"CREATE TABLE raw_lca AS {select}", [path.name, str(path)])
    else:
        have = {r[0].lower() for r in con.execute("SELECT column_name FROM information_schema.columns "
                                                  "WHERE table_name = 'raw_lca'").fetchall()}
        for col, col_type, *_ in con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(path)]).fetchall():
            if col.lower() not in have:
                con.execute(f'ALTER TABLE raw_lca ADD COLUMN "{col}" {col_type}')
        con.execute(f"INSERT INTO raw_lca BY NAME {select}", [path.name, str(path)])
    return con.execute("SELECT count(*) FROM raw_lca WHERE _staged_file = ?", [path.name]).fetchone()[0]


def load(staging_dir: Path = STAGING_DIR, db_path: Path = DB_PATH, full_refresh: bool = False) -> int:
    """Load new or changed staged files into raw_lca and return raw_lca's total row count."""
    files = sorted(staging_dir.glob("lca_fy*_q*.parquet"))
    if not files:
        raise FileNotFoundError(f"No staged Parquet files in {staging_dir}; run pipeline.extract first")

    db_path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(db_path)) as con:
        if full_refresh:
            con.execute("DROP TABLE IF EXISTS raw_lca; DROP TABLE IF EXISTS load_log")
        con.execute(LOG_DDL)
        logged = dict(con.execute("SELECT staged_file, sha256 FROM load_log").fetchall())

        for path in files:
            digest = fingerprint(path)
            if logged.get(path.name) == digest:
                print(f"skip  {path.name} (unchanged)")
                continue
            con.execute("BEGIN")
            try:
                if path.name in logged and _table_exists(con, "raw_lca"):
                    con.execute("DELETE FROM raw_lca WHERE _staged_file = ?", [path.name])
                n = _insert_file(con, path)
                con.execute("INSERT OR REPLACE INTO load_log VALUES (?, ?, ?, current_timestamp::TIMESTAMP)",
                            [path.name, digest, n])
                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK")
                raise
            print(f"{'reload' if path.name in logged else 'load'}  {path.name}: {n:,} rows")

        for name in sorted(set(logged) - {p.name for p in files}):
            print(f"note  {name} is in load_log but no longer staged; its rows are kept (use --full to drop)")

        rows = con.execute("SELECT count(*) FROM raw_lca").fetchone()[0]
    print(f"raw_lca: {rows:,} rows -> {db_path.name}")
    return rows


def main(argv: list[str]) -> int:
    load(full_refresh="--full" in argv)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
