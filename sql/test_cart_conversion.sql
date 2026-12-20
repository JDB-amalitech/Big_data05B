-- Test the cart-conversion signal without real data: rows dated 2030 so they are the latest,
-- inside a transaction that is rolled back (leaves no data).
BEGIN;
INSERT INTO scoreboard_minute (minute, category, views, cart_adds, purchases, revenue_ghs) VALUES
  ('2030-01-01 10:00+00', 'Fashion', 500, 100, 40, 0),   -- earlier that day: 40 of 100 carts bought
  ('2030-01-01 12:00+00', 'Fashion', 200,  60,  3, 0);   -- last 15 minutes: 3 of 60 carts bought
SELECT category, cart_adds_15min, purchases_15min, conversion_15min_pct, conversion_today_pct, signal
  FROM cart_conversion_now WHERE category = 'Fashion';
ROLLBACK;