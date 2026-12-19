-- TEST ONLY: empties every pipeline table, for a fresh, independent run.
-- Never run this on data Nana relies on. run.sh reset-test also deletes the checkpoint and archives landing/.
TRUNCATE raw_events, quarantine, scoreboard_minute, products, batches, stage_rows;