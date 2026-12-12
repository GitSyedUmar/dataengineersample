WITH maintbl AS (
  SELECT
  *,
  ROW_NUMBER() OVER (PARTITION BY policy_number ORDER BY policy_number ASC) as pol_rnk
  FROM xtbl
)

SELECT
  policy_id,
  event_type,
  customer_name,
  email,
  policy_number,
  amount_due,
  due_date,
  address_line,
  city
FROM
  maintbl
WHERE
  pol_rnk = 1
