-- Athena engine 3. Input: one JSON object per line, stable day/category per ID.
WITH ranked AS (
  SELECT *, row_number() OVER (PARTITION BY order_id ORDER BY ver DESC) AS rn
  FROM report870_24110052.raw_orders
), sums AS (
  SELECT order_day, category,
         sum(CASE WHEN order_status = 'PAID' THEN 1 ELSE 0 END) AS paid,
         sum(CASE WHEN order_status = 'CANCELLED' THEN 1 ELSE 0 END) AS cancelled,
         sum(CASE WHEN order_status = 'PAID' THEN cents ELSE 0 END) AS revenue_cents,
         sum(CASE WHEN order_status = 'PAID' THEN items ELSE 0 END) AS sold
  FROM ranked WHERE rn = 1
  GROUP BY order_day, category
)
SELECT order_day, category, paid, cancelled, revenue_cents, sold,
       round(CAST(revenue_cents AS double) / 100.0 / nullif(paid, 0), 2) AS aov_usd
FROM sums ORDER BY order_day, category;
