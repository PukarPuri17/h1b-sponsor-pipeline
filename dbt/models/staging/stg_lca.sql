-- Staging: type and clean the raw text columns. One row per filing, nothing dropped.
SELECT
    trim(case_number)                                          AS case_number,
    upper(trim(case_status))                                   AS case_status,
    upper(trim(visa_class))                                    AS visa_class,
    try_cast(received_date AS DATE)                            AS received_date,
    try_cast(decision_date AS DATE)                            AS decision_date,
    trim(employer_name)                                        AS employer_name,
    -- Same company is written many ways ("Acme, Inc.", "ACME INC"), so build a match key:
    -- upper case, punctuation removed, legal suffixes stripped, spaces collapsed.
    trim(regexp_replace(
        regexp_replace(
            regexp_replace(upper(employer_name), '[^A-Z0-9 ]', ' ', 'g'),
            '\b(INCORPORATED|INC|LLC|L L C|LLP|LTD|LIMITED|CORPORATION|CORP|CO|COMPANY|PLLC|PC|LP)\b', ' ', 'g'),
        '\s+', ' ', 'g'))                                      AS employer_key,
    upper(trim(employer_state))                                AS employer_state,
    trim(job_title)                                            AS job_title,
    trim(soc_code)                                             AS soc_code,
    trim(soc_title)                                            AS soc_title,
    upper(trim(full_time_position)) = 'Y'                      AS is_full_time,
    upper(trim(worksite_city))                                 AS worksite_city,
    upper(trim(worksite_state))                                AS worksite_state,
    try_cast(regexp_replace(wage_rate_of_pay_from, '[$,]', '', 'g') AS DOUBLE) AS wage_from,
    upper(trim(wage_unit_of_pay))                              AS wage_unit,
    try_cast(regexp_replace(prevailing_wage, '[$,]', '', 'g') AS DOUBLE)       AS prevailing_wage,
    upper(trim(pw_unit_of_pay))                                AS pw_unit,
    upper(trim(pw_wage_level))                                 AS pw_wage_level,
    try_cast(total_worker_positions AS INTEGER)                AS worker_positions,
    fiscal_year,
    fiscal_quarter,
    source_file,
    _staged_file,
    _loaded_at
FROM {{ source('raw', 'raw_lca') }}
