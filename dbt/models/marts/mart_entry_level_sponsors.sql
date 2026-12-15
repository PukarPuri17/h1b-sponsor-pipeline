-- Mart: employers that sponsor entry-level (prevailing wage Level I) full-time tech roles,
-- by job family and worksite state. This answers "who hires new grads on H-1B, where, for how much?"
SELECT
    employer_key,
    any_value(employer_name)                   AS employer_name,   -- one readable spelling
    job_family,
    worksite_state,
    count(*)                                   AS certified_filings,
    -- Upper bound only: one filing can request up to 100 positions (e.g. 32 Databricks
    -- filings x 100 in FY2026 Q4), so rank employers by certified_filings, not by this.
    sum(coalesce(worker_positions, 1))         AS positions_requested,
    round(median(annual_wage))                 AS median_annual_wage,
    min(decision_date)                         AS first_decision,
    max(decision_date)                         AS last_decision
FROM {{ ref('fct_h1b_certified') }}
WHERE pw_wage_level = 'I'
  AND is_full_time
  AND job_family NOT IN ('Non-tech', 'Other computer / math')
  AND annual_wage BETWEEN 20000 AND 1000000     -- drop obvious data-entry errors
GROUP BY employer_key, job_family, worksite_state
