# H-1B Sponsor Data Pipeline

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
data/raw/*.xlsx  ──extract──▶  data/warehouse/staging/*.parquet  ──load──▶  DuckDB warehouse
                                                                              │
                                                       transform (SQL models) ▼
                                                        clean tables + marts
                                                              │
                                                   data-quality tests (pytest)
```

| Layer | What it does |
|---|---|
| **Extract** | Reads each quarterly workbook once and converts it to Parquet (fast, typed, compressed) |
| **Load** | Loads all Parquet files into a `raw_lca` table in DuckDB, tagged with fiscal year and quarter |
| **Transform** | SQL models: standardize employer names, filter to certified H-1B cases, compute annual wages |
| **Marts** | Analysis-ready tables, such as sponsors of entry-level software roles by state |
| **Tests** | Data-quality checks: required columns, no duplicate case numbers, wages in a sane range |

## Tech

Python, DuckDB, SQL, Parquet, pytest, GitHub Actions

## Run it

```bash
python -m venv .venv
.venv\Scripts\activate          # Windows
pip install -r requirements.txt
# put one or more LCA_Disclosure_Data_FY20XX_QX.xlsx files in data/raw/
python -m pipeline.extract
python -m pipeline.load
python -m pipeline.transform
pytest
```

## Status

- [x] Project setup
- [x] Extract: Excel to Parquet
- [x] Load into DuckDB
- [x] Transform models (staging, fact, entry-level sponsors mart)
- [ ] Data-quality tests
- [ ] Scheduled CI run
