-- Test load_batch without Spark. Runs inside one transaction and rolls back: leaves no data.
BEGIN;
-- batch 0: header, a purchase, its exact copy, a view with an odd label and no price, a bad line
INSERT INTO stage_rows (run_name, batch_id, source_file, line_no, file_landed_at, raw_line, is_header, reason,
                        event_id, event_time, event_type, session_id, customer_id, product_id, category_label,
                        quantity, unit_price_ghs, price_source, device, city) VALUES
('test', 0, 'f1.csv', 1, now(), 'event_id,...', true,  NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
('test', 0, 'f1.csv', 2, now(), 'l2', false, NULL, 'e-1', now() - interval '5 s', 'purchase', 's-1', NULL, 9001, 'Fashion', 2, 100.00, 'feed', 'ios', 'Accra'),
('test', 0, 'f1.csv', 3, now(), 'l3', false, NULL, 'e-1', now() - interval '5 s', 'purchase', 's-1', NULL, 9001, 'Fashion', 2, 100.00, 'feed', 'ios', 'Accra'),
('test', 0, 'f1.csv', 4, now(), 'l4', false, NULL, 'e-2', now() - interval '5 s', 'view',     's-2', NULL, 9001, 'groceries', 1, NULL, NULL, 'ios', 'Accra'),
('test', 0, 'f1.csv', 5, now(), 'l5', false, 'event_time unparseable', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);
SELECT load_batch('test', 0, 1800) AS batch0;
SELECT load_batch('test', 0, 1800) AS batch0_retried;              -- must say: already committed: skipped

-- batch 1: a re-upload of e-1 (same content), and e-1 re-used with a different quantity
INSERT INTO stage_rows (run_name, batch_id, source_file, line_no, file_landed_at, raw_line, is_header, reason,
                        event_id, event_time, event_type, session_id, customer_id, product_id, category_label,
                        quantity, unit_price_ghs, price_source, device, city)
SELECT 'test', 1, 'f2.csv', 2, now(), 'l2', false, NULL, event_id, event_time, event_type, session_id, customer_id,
       product_id, 'Fashion', quantity, unit_price_ghs, 'feed', device, city FROM raw_events WHERE event_id = 'e-1'
UNION ALL
SELECT 'test', 1, 'f2.csv', 3, now(), 'l3', false, NULL, event_id, event_time, event_type, session_id, customer_id,
       product_id, 'Fashion', 5, unit_price_ghs, 'feed', device, city FROM raw_events WHERE event_id = 'e-1';
SELECT load_batch('test', 1, 1800) AS batch1_reupload;

SELECT event_id, event_type, category, quantity, unit_price_ghs, price_source FROM raw_events WHERE run_name = 'test' ORDER BY 1;
SELECT category, views, cart_adds, purchases, revenue_ghs FROM scoreboard_minute;
SELECT source_file, line_no, reason FROM quarantine WHERE run_name = 'test' ORDER BY 1, 2;
ROLLBACK;