# H-1B Sponsor Data Pipeline

[![Tests](https://github.com/PukarPuri17/h1b-sponsor-pipeline/actions/workflows/tests.yml/badge.svg)](https://github.com/PukarPuri17/h1b-sponsor-pipeline/actions/workflows/tests.yml)

A data pipeline that turns the U.S. Department of Labor's public H-1B filing records
(Labor Condition Applications, or LCAs) into a clean, queryable warehouse, to answer
questions like: **which employers sponsor entry-level computer science roles, where,
and at what salary?**

## Data source

Quarterly LCA disclosure files published by the DOL Office of Foreign Labor Certification:
<https://www.dol.gov/agencies/eta/foreign-labor/performance>

Each file is an Excel workbook with one row per LCA filing (employer, job title, SOC
occupation code, worksite, wage, case status, dates). The DOL site blocks automated
downloads, so files are downloaded by hand into `data/raw/`.

## Architecture

```
data/raw/*.xlsx ──extract──▶ staging/*.parquet ──load (incremental)──▶ DuckDB raw_lca ──dbt build──▶ stg_lca
                                                     │                                                    │
                                              load_log (SHA-256                       fct_h1b_certified (incremental)
                                              per staged file)                                            │
                                                                               mart_entry_level_sponsors (table)

Orchestrated by Dagster: a sensor starts a run when a new DOL workbook lands, a weekly schedule re-runs as a
safety net, and every dbt test shows up as an asset check.
```

| Layer | What it does |
|---|---|
| **Extract** | Reads each quarterly workbook once and converts it to Parquet (fast, typed, compressed) |
| **Load** | Adds only new or changed Parquet files to `raw_lca`; each file's SHA-256 is kept in `load_log`, a changed file replaces only its own rows, and a column that appears in a newer year is added instead of breaking the load |
| **Transform (dbt)** | `stg_lca` types and cleans every row; `fct_h1b_certified` keeps certified H-1B cases, one per case, wages yearly; `mart_entry_level_sponsors` ranks entry-level sponsors |
| **Data tests (dbt)** | Unique and not-null keys, accepted job families and quarters, wages in a sane range, unique mart grain; a failed test stops the models downstream of it |
| **Orchestration (Dagster)** | Extract, load and each dbt model are assets with lineage; new-file sensor, weekly schedule |
| **Tests (pytest)** | Unit tests per stage, incremental scenarios, the Dagster job end to end, and checks on the real warehouse |

### How the incremental fact table works

`fct_h1b_certified` is a dbt incremental model (`delete+insert` on `case_number`). A run looks only at cases
that appear in files loaded since the last run, but for those cases it considers **every** staged row,
older quarters included, and keeps the latest decision. So:

- a new quarter adds its cases and updates cases that got a later decision;
- backfilling an older quarter never overwrites a newer decision;
- a test checks that an incremental run gives exactly the same table as `--full-refresh`.

Known limit: if DOL republishes a file with a case *removed*, the incremental run keeps that case. Run
`python -m pipeline.transform --full-refresh` after such a correction.

## Tech

Python, SQL, DuckDB, dbt (dbt-duckdb), Dagster, Parquet, pytest, GitHub Actions

## Run it

```bash
python -m venv .venv
.venv\Scripts\activate          # Windows
pip install -r requirements.txt
# put one or more LCA_Disclosure_Data_FY20XX_QX.xlsx files in data/raw/

# one run, step by step
python -m pipeline.extract
python -m pipeline.load
python -m pipeline.transform     # dbt build: models + data tests

# or the whole job through Dagster (UI at http://localhost:3000)
dagster dev -m orchestration.definitions
dagster job execute -m orchestration.definitions -j refresh_warehouse

pytest
```

On the full FY2026 Q4 file (119,207 rows) the Dagster job runs in about 40 seconds on a laptop; a rerun
with no new file skips the load and processes 0 rows in the fact table.

## First results (FY2026 Q4, one quarter)

119,207 filings loaded → 103,500 certified H-1B cases after filtering and de-duplication.
Entry level means prevailing wage Level I, full-time.

| Job family | Entry-level positions requested | Employers | Median yearly wage |
|---|---|---|---|
| Software developer | 3,755 | 1,265 | $103,397 |
| Data scientist | 2,663 | 450 | $90,000 |
| Database / data engineering | 296 | 125 | $97,686 |
| QA / test | 215 | 141 | $82,000 |
| Systems analyst | 196 | 162 | $84,943 |
| IT support / network | 129 | 85 | $79,666 |

Most certified entry-level tech filings: Meta (269), Amazon.com Services (202), Deloitte Consulting (157), Walmart (78).

**Data issues found and handled**
- One filing can request up to 100 positions (Databricks filed 32 × 100), so employers are ranked by
  filings, and `positions_requested` is treated as an upper bound.
- Source typos produce impossible wages (max $762M a year); the mart keeps $20k–$1M.
- The same company files under several legal entities (Amazon.com Services, Amazon Web Services,
  Amazon Development Center), which are kept separate for now.

## Author

**Pukar Puri**: [GitHub](https://github.com/PukarPuri17) · [LinkedIn](https://www.linkedin.com/in/pukar-puri-pp2003) · [Portfolio](https://pukarpuri17.github.io)

## Status

- [x] Project setup
- [x] Extract: Excel to Parquet
- [x] Load into DuckDB
- [x] Transform models (staging, fact, entry-level sponsors mart)
- [x] Data-quality tests on the real warehouse
- [x] dbt models and tests, with an incremental fact table
- [x] Incremental raw loads (file fingerprints, schema drift handled)
- [x] Dagster orchestration: assets, asset checks, new-file sensor, weekly schedule
- [ ] More quarters (FY2024–FY2026) for trends
- [x] CI: GitHub Actions runs the tests on every push and weekly (Python 3.12 and 3.13)
