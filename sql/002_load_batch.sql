-- load_batch: moves one staged micro-batch into the curated tables in ONE transaction.
-- Called by the streaming job after it fills stage_rows. Safe to call again for the same batch.
CREATE OR REPLACE FUNCTION load_batch(p_run text, p_batch bigint, p_late_s integer)
RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    v_lines int; v_headers int; v_files int; v_first timestamptz; v_last timestamptz;
    v_loaded int; v_dups int; v_conf int; v_quar int;
BEGIN
    PERFORM set_config('timezone', 'UTC', true);            -- minutes cut in UTC (= Ghana time)

    -- 1. a batch Spark re-runs after a crash, but which already committed: change nothing
    IF EXISTS (SELECT 1 FROM batches WHERE run_name = p_run AND batch_id = p_batch) THEN
        DELETE FROM stage_rows WHERE run_name = p_run AND batch_id = p_batch;
        RETURN 'already committed: skipped';
    END IF;

    SELECT count(*), count(*) FILTER (WHERE is_header), count(DISTINCT source_file),
           min(file_landed_at), max(file_landed_at)
      INTO v_lines, v_headers, v_files, v_first, v_last
      FROM stage_rows WHERE run_name = p_run AND batch_id = p_batch;

    -- 2. learn the catalogue from correctly labelled rows (category; price from GHS rows only)
    INSERT INTO products (product_id, category, price_ghs, first_seen_file)
    SELECT DISTINCT ON (product_id) product_id, category_label,
           CASE WHEN price_source = 'feed' THEN unit_price_ghs END, source_file
      FROM stage_rows
     WHERE run_name = p_run AND batch_id = p_batch AND NOT is_header AND reason IS NULL
       AND category_label IN ('Phones and Accessories', 'Appliances', 'Fashion', 'Groceries')
     ORDER BY product_id, (price_source = 'feed') DESC NULLS LAST, source_file, line_no
    ON CONFLICT (product_id) DO UPDATE SET price_ghs = COALESCE(products.price_ghs, EXCLUDED.price_ghs);

    -- 3. resolve category and price, and decide each data line's outcome
    DROP TABLE IF EXISTS lb_rows;
    CREATE TEMP TABLE lb_rows ON COMMIT DROP AS
    WITH r1 AS (
        SELECT s.*, p.category,
               COALESCE(s.unit_price_ghs, p.price_ghs) AS price,
               CASE WHEN s.unit_price_ghs IS NULL THEN 'catalogue' ELSE s.price_source END AS psrc,
               CASE WHEN s.reason IS NOT NULL THEN s.reason
                    WHEN p.category IS NULL THEN 'product not in catalogue'
                    WHEN COALESCE(s.unit_price_ghs, p.price_ghs) IS NULL THEN 'price unreadable, product price unknown'
               END AS bad
          FROM stage_rows s LEFT JOIN products p USING (product_id)
         WHERE s.run_name = p_run AND s.batch_id = p_batch AND NOT s.is_header),
    r2 AS (
        SELECT r1.*,
               md5(concat_ws('|', event_time, event_type, product_id, quantity, price,
                             coalesce(session_id, ''), coalesce(customer_id, ''))) AS content,
               row_number() OVER w AS rn,
               first_value(md5(concat_ws('|', event_time, event_type, product_id, quantity, price,
                                         coalesce(session_id, ''), coalesce(customer_id, '')))) OVER w AS first_content
          FROM r1
        WINDOW w AS (PARTITION BY (bad IS NULL), event_id ORDER BY source_file, line_no))
    SELECT r2.*,
           CASE WHEN bad IS NOT NULL THEN bad
                WHEN rn > 1 AND content = first_content THEN 'duplicate'
                WHEN rn > 1 THEN 'conflict: event_id already used with different content'
           END AS outcome
      FROM r2;

    -- against events loaded by earlier batches: same content = duplicate, else conflict
    UPDATE lb_rows c
       SET outcome = CASE WHEN md5(concat_ws('|', r.event_time, r.event_type, r.product_id, r.quantity,
                                             r.unit_price_ghs, coalesce(r.session_id, ''),
                                             coalesce(r.customer_id, ''))) = c.content
                          THEN 'duplicate'
                          ELSE 'conflict: event_id already used with different content' END
      FROM raw_events r
     WHERE c.outcome IS NULL AND r.event_id = c.event_id;
    UPDATE lb_rows SET outcome = 'loaded' WHERE outcome IS NULL;

    -- 4. insert new events, and add ONLY the inserted rows to the scoreboard, in one statement
    WITH ins AS (
        INSERT INTO raw_events (event_id, event_time, event_type, session_id, customer_id, product_id,
                                category, quantity, unit_price_ghs, price_source, device, city,
                                source_file, line_no, file_landed_at, lateness_s, on_scoreboard,
                                run_name, batch_id)
        SELECT event_id, event_time, event_type, session_id, customer_id, product_id,
               category, quantity, price, psrc, device, city,
               source_file, line_no, file_landed_at,
               extract(epoch FROM file_landed_at - event_time)::int,
               extract(epoch FROM file_landed_at - event_time) <= p_late_s,
               run_name, batch_id
          FROM lb_rows WHERE outcome = 'loaded'
        ON CONFLICT (event_id) DO NOTHING
        RETURNING event_time, event_type, category, quantity, unit_price_ghs, on_scoreboard)
    INSERT INTO scoreboard_minute AS sb (minute, category, views, cart_adds, purchases, revenue_ghs)
    SELECT date_trunc('minute', event_time), category,
           count(*) FILTER (WHERE event_type = 'view'),
           count(*) FILTER (WHERE event_type = 'cart_add'),
           count(*) FILTER (WHERE event_type = 'purchase'),
           coalesce(sum(quantity * unit_price_ghs) FILTER (WHERE event_type = 'purchase'), 0)
      FROM ins WHERE on_scoreboard
     GROUP BY 1, 2
    ON CONFLICT (minute, category) DO UPDATE
       SET views = sb.views + EXCLUDED.views, cart_adds = sb.cart_adds + EXCLUDED.cart_adds,
           purchases = sb.purchases + EXCLUDED.purchases, revenue_ghs = sb.revenue_ghs + EXCLUDED.revenue_ghs,
           updated_at = clock_timestamp();

    -- 5. every line not loaded is kept, with its reason
    INSERT INTO quarantine (source_file, line_no, reason, event_id, raw_line, file_landed_at, run_name, batch_id)
    SELECT source_file, line_no, outcome, event_id, raw_line, file_landed_at, run_name, batch_id
      FROM lb_rows WHERE outcome <> 'loaded'
    ON CONFLICT (source_file, line_no) DO NOTHING;

    SELECT count(*) FILTER (WHERE outcome = 'loaded'),
           count(*) FILTER (WHERE outcome = 'duplicate'),
           count(*) FILTER (WHERE outcome LIKE 'conflict%'),
           count(*) FILTER (WHERE outcome NOT IN ('loaded', 'duplicate') AND outcome NOT LIKE 'conflict%')
      INTO v_loaded, v_dups, v_conf, v_quar FROM lb_rows;

    -- 6. record the batch (its existence marks it as committed) and empty the staging rows
    INSERT INTO batches (run_name, batch_id, files, lines_read, header_lines, loaded, duplicates,
                         conflicts, quarantined, first_landed_at, last_landed_at)
    VALUES (p_run, p_batch, v_files, v_lines, v_headers, v_loaded, v_dups, v_conf, v_quar, v_first, v_last);
    DELETE FROM stage_rows WHERE run_name = p_run AND batch_id = p_batch;
    DROP TABLE IF EXISTS lb_rows;

    RETURN format('lines %s = headers %s + loaded %s + duplicates %s + conflicts %s + quarantined %s',
                  v_lines, v_headers, v_loaded, v_dups, v_conf, v_quar);
END $$;