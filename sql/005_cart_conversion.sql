-- Improvement: spot "adding to cart but not buying" while a promotion is running.
-- Per category, the last 15 minutes vs that category's own rate over the whole day so far.
-- Built only from the scoreboard, so it is as fresh and as duplicate-safe as the scoreboard. Safe to re-run.
CREATE OR REPLACE VIEW cart_conversion_now AS
WITH latest AS (SELECT max(minute) AS m FROM scoreboard_minute),
recent AS (
    SELECT category, sum(cart_adds) AS cart_adds, sum(purchases) AS purchases
      FROM scoreboard_minute, latest
     WHERE minute > latest.m - interval '15 minutes'
     GROUP BY category),
today AS (
    SELECT category, sum(cart_adds) AS cart_adds, sum(purchases) AS purchases
      FROM scoreboard_minute, latest
     WHERE minute >= date_trunc('day', latest.m)
     GROUP BY category)
SELECT r.category,
       r.cart_adds AS cart_adds_15min,
       r.purchases AS purchases_15min,
       round(100.0 * r.purchases / nullif(r.cart_adds, 0), 1) AS conversion_15min_pct,
       round(100.0 * t.purchases / nullif(t.cart_adds, 0), 1) AS conversion_today_pct,
       CASE WHEN r.cart_adds >= 20
             AND 100.0 * r.purchases / nullif(r.cart_adds, 0)
                 < 0.5 * (100.0 * t.purchases / nullif(t.cart_adds, 0))
            THEN 'LOW: carts not turning into purchases'
            ELSE 'normal' END AS signal
  FROM recent r JOIN today t USING (category)
 ORDER BY conversion_15min_pct NULLS LAST;