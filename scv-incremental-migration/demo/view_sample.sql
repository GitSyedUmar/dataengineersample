WITH maintbl AS (
  SELECT
  *,
  ROW_NUMBER() OVER (PARTITION BY abc_policynum ORDER BY abc_policynum DESC) as pol_rnk
  FROM xtbl
)

SELECT
  abc_policy,
  abc_city
FROM
  maintbl
WHERE
  pol_rnk = 1
