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
- [ ] More quarters (FY2024–FY2026) for trends
- [x] CI: GitHub Actions runs the tests on every push and weekly (Python 3.12 and 3.13)
