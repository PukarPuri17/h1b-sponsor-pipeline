-- Fact table: certified H-1B filings, one row per case, wages converted to yearly.
--
-- Incremental: a run processes only cases that appear in files loaded since the last run
-- (rows whose _loaded_at is newer than this table's watermark). For those cases it looks at
-- every staged row, old quarters included, and keeps the latest decision, then replaces the
-- case in this table (delete+insert on case_number). Backfilling an older quarter therefore
-- never overwrites a newer decision. `dbt build --full-refresh` rebuilds from scratch.
{{ config(materialized='incremental', unique_key='case_number', incremental_strategy='delete+insert') }}

WITH certified AS (
    SELECT *
    FROM {{ ref('stg_lca') }}
    WHERE visa_class = 'H-1B'
      AND case_status = 'CERTIFIED'
      AND case_number IS NOT NULL
),
{% if is_incremental() %}
changed_cases AS (
    SELECT DISTINCT case_number
    FROM certified
    WHERE _loaded_at > (SELECT coalesce(max(_processed_watermark), '1900-01-01'::TIMESTAMP) FROM {{ this }})
),
in_scope AS (
    SELECT * FROM certified WHERE case_number IN (SELECT case_number FROM changed_cases)
),
{% else %}
in_scope AS (
    SELECT * FROM certified
),
{% endif %}
deduped AS (
    -- A case can appear in more than one quarterly file; keep the latest decision.
    SELECT *
    FROM in_scope
    QUALIFY row_number() OVER (
        PARTITION BY case_number
        ORDER BY decision_date DESC NULLS LAST, fiscal_year DESC, fiscal_quarter DESC
    ) = 1
)
SELECT
    case_number,
    decision_date,
    fiscal_year,
    fiscal_quarter,
    employer_name,
    employer_key,
    job_title,
    soc_code,
    soc_title,
    -- Group SOC occupation codes into the job families this project tracks.
    CASE
        WHEN soc_code LIKE '15-1252%' OR soc_code LIKE '15-1132%' OR soc_code LIKE '15-1133%' THEN 'Software developer'
        WHEN soc_code LIKE '15-1253%'                                                        THEN 'QA / test'
        WHEN soc_code LIKE '15-2051%'                                                        THEN 'Data scientist'
        WHEN soc_code LIKE '15-1242%' OR soc_code LIKE '15-1243%'                            THEN 'Database / data engineering'
        WHEN soc_code LIKE '15-1211%'                                                        THEN 'Systems analyst'
        WHEN soc_code LIKE '15-1212%'                                                        THEN 'Information security'
        WHEN soc_code LIKE '15-1231%' OR soc_code LIKE '15-1232%' OR soc_code LIKE '15-1244%' THEN 'IT support / network'
        WHEN soc_code LIKE '15-%'                                                            THEN 'Other computer / math'
        ELSE 'Non-tech'
    END AS job_family,
    is_full_time,
    worksite_city,
    worksite_state,
    pw_wage_level,
    worker_positions,
    CASE wage_unit
        WHEN 'YEAR'      THEN wage_from
        WHEN 'MONTH'     THEN wage_from * 12
        WHEN 'BI-WEEKLY' THEN wage_from * 26
        WHEN 'WEEK'      THEN wage_from * 52
        WHEN 'HOUR'      THEN wage_from * 2080
    END AS annual_wage,
    -- watermark for the next incremental run: the newest load this run has seen
    (SELECT max(_loaded_at) FROM in_scope) AS _processed_watermark
FROM deduped
