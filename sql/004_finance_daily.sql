-- A day's purchases for Finance: from raw_events, so every late purchase is included. Safe to re-run.
CREATE OR REPLACE VIEW finance_daily_purchases AS
SELECT (event_time AT TIME ZONE 'UTC')::date AS day,
       count(*)                       AS purchases,
       sum(quantity)                  AS units,
       sum(quantity * unit_price_ghs) AS revenue_ghs
  FROM raw_events
 WHERE event_type = 'purchase'
 GROUP BY 1;