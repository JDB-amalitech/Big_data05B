-- Kloud Kart live shopper events: every table the streaming job writes.
-- Safe to re-run (IF NOT EXISTS). No passwords here: the job reads them from the environment.

-- Product catalogue, learned from the feed: category and price from correctly labelled GHS rows.
CREATE TABLE IF NOT EXISTS products (
    product_id      integer PRIMARY KEY,
    category        text NOT NULL,
    price_ghs       numeric(12,2),
    first_seen_file text NOT NULL,
    learned_at      timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- Every valid event exactly once. The primary key is what makes re-uploads and retries harmless.
CREATE TABLE IF NOT EXISTS raw_events (
    event_id        text PRIMARY KEY,
    event_time      timestamptz NOT NULL,
    event_type      text NOT NULL CHECK (event_type IN ('view', 'cart_add', 'purchase')),
    session_id      text,
    customer_id     text,
    product_id      integer NOT NULL,
    category        text NOT NULL,
    quantity        integer NOT NULL CHECK (quantity > 0),
    unit_price_ghs  numeric(12,2) NOT NULL,
    price_source    text NOT NULL CHECK (price_source IN ('feed', 'feed_pesewas', 'catalogue')),
    device          text,
    city            text,
    source_file     text NOT NULL,
    line_no         integer NOT NULL,
    file_landed_at  timestamptz NOT NULL,              -- when the file appeared in the landing folder
    lateness_s      integer NOT NULL,                  -- file landed minus event time, in seconds
    on_scoreboard   boolean NOT NULL,                  -- false when later than the late-data threshold
    run_name        text NOT NULL,
    batch_id        bigint NOT NULL,
    loaded_at       timestamptz NOT NULL DEFAULT clock_timestamp()   -- when it became queryable
);
CREATE INDEX IF NOT EXISTS raw_events_event_time ON raw_events (event_time);
CREATE INDEX IF NOT EXISTS raw_events_loaded_at  ON raw_events (loaded_at);

-- Every line that could not be loaded, with the reason. One row per line of a received file.
CREATE TABLE IF NOT EXISTS quarantine (
    source_file     text NOT NULL,
    line_no         integer NOT NULL,
    reason          text NOT NULL,
    event_id        text,
    raw_line        text,
    file_landed_at  timestamptz,
    run_name        text NOT NULL,
    batch_id        bigint NOT NULL,
    loaded_at       timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (source_file, line_no)
);

-- Nana's live scoreboard: counts per minute (of the event) and category.
CREATE TABLE IF NOT EXISTS scoreboard_minute (
    minute          timestamptz NOT NULL,
    category        text NOT NULL,
    views           integer NOT NULL DEFAULT 0,
    cart_adds       integer NOT NULL DEFAULT 0,
    purchases       integer NOT NULL DEFAULT 0,
    revenue_ghs     numeric(14,2) NOT NULL DEFAULT 0,
    updated_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (minute, category)
);

-- One row per committed micro-batch: the per-batch reconciliation and the freshness measurements.
CREATE TABLE IF NOT EXISTS batches (
    run_name        text NOT NULL,
    batch_id        bigint NOT NULL,
    files           integer NOT NULL,
    lines_read      integer NOT NULL,
    header_lines    integer NOT NULL,
    loaded          integer NOT NULL,
    duplicates      integer NOT NULL,
    conflicts       integer NOT NULL,
    quarantined     integer NOT NULL,
    first_landed_at timestamptz,
    last_landed_at  timestamptz,
    committed_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_name, batch_id)
);

-- Staging for one micro-batch: filled by Spark, emptied in the same transaction that loads it.
-- UNLOGGED: faster to write, and safe to lose, because a retried batch fills it again.
CREATE UNLOGGED TABLE IF NOT EXISTS stage_rows (
    run_name        text NOT NULL,
    batch_id        bigint NOT NULL,
    source_file     text NOT NULL,
    line_no         integer NOT NULL,
    file_landed_at  timestamptz NOT NULL,
    raw_line        text,
    is_header       boolean NOT NULL,
    reason          text,                              -- NULL = passed Spark's checks
    event_id        text,
    event_time      timestamptz,
    event_type      text,
    session_id      text,
    customer_id     text,
    product_id      integer,
    category_label  text,
    quantity        integer,
    unit_price_ghs  numeric(12,2),
    price_source    text,
    device          text,
    city            text
);
CREATE INDEX IF NOT EXISTS stage_rows_batch ON stage_rows (run_name, batch_id);