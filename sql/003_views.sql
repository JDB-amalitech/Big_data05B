-- Views the orchestrator uses to prove the numbers. Safe to re-run.

-- The scoreboard as it SHOULD be, recomputed from the raw events (same rule: on_scoreboard rows only).
CREATE OR REPLACE VIEW scoreboard_expected AS
SELECT date_trunc('minute', event_time) AS minute, category,
       count(*) FILTER (WHERE event_type = 'view')::int     AS views,
       count(*) FILTER (WHERE event_type = 'cart_add')::int AS cart_adds,
       count(*) FILTER (WHERE event_type = 'purchase')::int AS purchases,
       coalesce(sum(quantity * unit_price_ghs) FILTER (WHERE event_type = 'purchase'), 0)::numeric(14,2) AS revenue_ghs
  FROM raw_events WHERE on_scoreboard
 GROUP BY 1, 2;

-- Rows where the live scoreboard and the recomputed one differ. Zero rows = nothing counted twice or missed.
CREATE OR REPLACE VIEW scoreboard_diff AS
(SELECT 'live only' AS side, minute, category, views, cart_adds, purchases, revenue_ghs FROM scoreboard_minute
 EXCEPT SELECT 'live only', * FROM scoreboard_expected)
UNION ALL
(SELECT 'expected only', * FROM scoreboard_expected
 EXCEPT SELECT 'expected only', minute, category, views, cart_adds, purchases, revenue_ghs FROM scoreboard_minute);

-- Freshness per batch: oldest file in the batch (worst case) and newest file, landed -> committed.
CREATE OR REPLACE VIEW batch_latency AS
SELECT run_name, batch_id, files, lines_read, committed_at,
       round(extract(epoch FROM committed_at - first_landed_at)::numeric, 1) AS oldest_file_s,
       round(extract(epoch FROM committed_at - last_landed_at)::numeric, 1)  AS newest_file_s
  FROM batches;

-- Rebuild the live scoreboard from the raw events (used for recovery and for drill 2).
CREATE OR REPLACE FUNCTION rebuild_scoreboard() RETURNS text LANGUAGE plpgsql AS $$
BEGIN
    PERFORM set_config('timezone', 'UTC', true);
    TRUNCATE scoreboard_minute;
    INSERT INTO scoreboard_minute (minute, category, views, cart_adds, purchases, revenue_ghs)
    SELECT minute, category, views, cart_adds, purchases, revenue_ghs FROM scoreboard_expected;
    RETURN format('scoreboard rebuilt: %s rows', (SELECT count(*) FROM scoreboard_minute));
END $$;