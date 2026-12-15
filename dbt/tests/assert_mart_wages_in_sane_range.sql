-- Source typos produce impossible wages (up to $762M a year); the mart must only keep $20k to $1M.
SELECT *
FROM {{ ref('mart_entry_level_sponsors') }}
WHERE median_annual_wage NOT BETWEEN 20000 AND 1000000
