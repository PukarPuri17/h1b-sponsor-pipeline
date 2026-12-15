-- Fails if more than 0.1% of certified cases have a wage unit the model cannot convert to yearly.
SELECT avg((annual_wage IS NULL)::INT) AS missing_share
FROM {{ ref('fct_h1b_certified') }}
HAVING avg((annual_wage IS NULL)::INT) > 0.001
