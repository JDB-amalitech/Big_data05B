"""Kloud Kart live shopper events: Spark Structured Streaming job.

Watches the landing folder, reads each new CSV file whole, parses every line, and hands each
micro-batch to PostgreSQL's load_batch() (sql/002_load_batch.sql), which loads it in ONE transaction:
duplicates, retried batches and re-uploads change nothing. Credentials come from the environment only.
Run: docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_events.py"""
import datetime as dt
import os
import sys

from pyspark.sql import SparkSession, functions as F

LANDING = os.environ.get("LANDING_PATH", "/opt/kloudkart/landing")
CHECKPOINTS = os.environ.get("CHECKPOINT_PATH", "/opt/kloudkart/checkpoints")
RUN_NAME = os.environ.get("RUN_NAME", "events_v1")            # one checkpoint folder per run name
TRIGGER = os.environ.get("TRIGGER_INTERVAL", "5 seconds")      # how often to look for new files
MAX_FILES = os.environ.get("MAX_FILES_PER_TRIGGER", "200")    # caps one batch, keeps latency bounded
LATE_THRESHOLD_S = 30 * 60      # late-data ADR: events over 30 min late are kept, but not on the scoreboard
PRODUCT_ID_MIN, PRODUCT_ID_MAX = 9000, 9999   # data_findings: real products 9001-9026; 50000-59999 unknown
FIELDS = ["event_id", "event_time", "session_id", "customer_id", "product_id", "category",
          "event_type", "quantity", "unit_price", "currency", "device", "city"]
EVENT_TYPES = {"view": "view", "page_view": "view", "product_view": "view",          # data_findings #2
               "add_to_cart": "cart_add", "cart_add": "cart_add", "addtocart": "cart_add",
               "purchase": "purchase", "checkout": "purchase"}
FIELD_SPLIT = r',(?=(?:[^"]*"[^"]*")*[^"]*$)'                  # commas outside double quotes
STAGE_COLS = ["run_name", "batch_id", "source_file", "line_no", "file_landed_at", "raw_line", "is_header",
              "reason", "event_id", "event_time", "event_type", "session_id", "customer_id", "product_id",
              "category_label", "quantity", "unit_price_ghs", "price_source", "device", "city"]


def pg_settings():
    """JDBC URL and properties from the environment; stop loudly if anything is missing."""
    missing = [v for v in ("PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD") if not os.environ.get(v)]
    if missing:
        sys.exit(f"missing environment variables: {', '.join(missing)} (set them in .env)")
    url = (f"jdbc:postgresql://{os.environ['PGHOST']}:{os.environ['PGPORT']}/{os.environ['PGDATABASE']}"
           "?reWriteBatchedInserts=true")                                   # faster bulk inserts
    return url, {"user": os.environ["PGUSER"], "password": os.environ["PGPASSWORD"],
                 "driver": "org.postgresql.Driver"}


def sql_value(spark, url, props, query, params):
    """Run one SQL statement through the JDBC driver; return the first column of the first row, if any."""
    jprops = spark._jvm.java.util.Properties()
    jprops.setProperty("user", props["user"])
    jprops.setProperty("password", props["password"])
    conn = spark._jvm.java.sql.DriverManager.getConnection(url, jprops)
    try:
        st = conn.prepareStatement(query)
        for i, p in enumerate(params, 1):
            st.setString(i, str(p))                     # the SQL casts each parameter to its real type
        if st.execute():
            rs = st.getResultSet()
            return rs.getString(1) if rs.next() else None
        return None
    finally:
        conn.close()


def parse(files):
    """One row per non-empty line, with its file, line number, landed time, parsed fields and a reason."""
    lines = (files.select(F.col("_metadata.file_name").alias("source_file"),
                          F.col("_metadata.file_modification_time").alias("file_landed_at"),
                          F.posexplode(F.split("value", r"\r?\n")).alias("pos", "raw_line"))
                  .filter(F.trim("raw_line") != "")
                  .withColumn("line_no", F.col("pos") + 1))
    schema = ", ".join(f"{c} STRING" for c in FIELDS + ["extra_column"])
    p = (lines.withColumn("is_header", F.col("raw_line").startswith("event_id,"))
              .withColumn("n_fields", F.size(F.split("raw_line", FIELD_SPLIT)))
              .withColumn("f", F.from_csv("raw_line", schema, {"mode": "PERMISSIVE"})))

    t = F.trim(F.col("f.event_time"))                                     # the 4 formats, all UTC
    event_time = (F.when(t.rlike(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$"),
                         F.try_to_timestamp(t, F.lit("yyyy-MM-dd HH:mm:ss")))
                   .when(t.rlike(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}[+-]\d{2}:\d{2}$"),
                         F.try_to_timestamp(t, F.lit("yyyy-MM-dd'T'HH:mm:ssXXX")))
                   .when(t.rlike(r"^\d{13}$"), F.timestamp_millis(t.cast("long")))
                   .when(t.rlike(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$"),
                         F.try_to_timestamp(t, F.lit("dd/MM/yyyy HH:mm"))))
    type_map = F.create_map(*[F.lit(x) for kv in EVENT_TYPES.items() for x in kv])
    event_type = type_map[F.lower(F.trim(F.col("f.event_type")))]
    pid = F.expr("try_cast(trim(f.product_id) AS INT)")
    qty = F.expr("try_cast(trim(f.quantity) AS INT)")
    price, cur = F.trim(F.col("f.unit_price")), F.trim(F.col("f.currency"))
    numeric = price.rlike(r"^\d+(\.\d+)?$")
    unit_price = (F.when(numeric & (cur == "GHp"), (price.cast("decimal(14,2)") / 100).cast("decimal(12,2)"))
                   .when(numeric & (cur == "GHS"), price.cast("decimal(12,2)")))        # else NULL: catalogue
    price_source = F.when(numeric & (cur == "GHp"), "feed_pesewas").when(numeric & (cur == "GHS"), "feed")
    blank = lambda c: F.when(F.trim(c) == "", None).otherwise(F.trim(c))

    reason = (F.when(F.col("n_fields") < 12, F.concat(F.lit("cut-off row: "), F.col("n_fields").cast("string"),
                                                      F.lit(" of 12 fields")))
               .when(blank(F.col("f.event_id")).isNull(), "missing event_id")
               .when(event_time.isNull(), "event_time unparseable")
               .when(event_type.isNull(), "unknown event type")
               .when(blank(F.col("f.product_id")).isNull(), "missing product_id")
               .when(pid.isNull() | (pid < PRODUCT_ID_MIN) | (pid > PRODUCT_ID_MAX), "unknown product_id")
               .when(qty.isNull() | (qty <= 0), "quantity not a positive number")
               .when(~cur.isin("GHS", "GHp"), "unknown currency"))

    return p.select("source_file", "line_no", "file_landed_at", "raw_line", "is_header",
                    reason.alias("reason"),
                    blank(F.col("f.event_id")).alias("event_id"),
                    event_time.alias("event_time"),
                    event_type.alias("event_type"),
                    blank(F.col("f.session_id")).alias("session_id"),
                    blank(F.col("f.customer_id")).alias("customer_id"),
                    pid.alias("product_id"),
                    F.col("f.category").alias("category_label"),
                    qty.alias("quantity"),
                    unit_price.alias("unit_price_ghs"),
                    price_source.alias("price_source"),
                    blank(F.col("f.device")).alias("device"),
                    F.trim(F.regexp_replace("f.city", r",.*$", "")).alias("city"))    # drop ", Greater Accra"


def make_loader(spark, url, props):
    def load(batch_df, batch_id):
        started = dt.datetime.now(dt.timezone.utc)
        done = sql_value(spark, url, props,
                         "SELECT count(*) FROM batches WHERE run_name = ? AND batch_id = ?::bigint",
                         [RUN_NAME, batch_id])
        if done != "0":                                       # committed before a crash: nothing to do
            print(f"{started:%Y-%m-%d %H:%M:%S} UTC batch {batch_id}: already committed, skipped", flush=True)
            return
        sql_value(spark, url, props, "DELETE FROM stage_rows WHERE run_name = ? AND batch_id = ?::bigint",
                  [RUN_NAME, batch_id])                       # leftovers of an interrupted attempt
        (batch_df.withColumn("run_name", F.lit(RUN_NAME))
                 .withColumn("batch_id", F.lit(batch_id).cast("long"))
                 .select(*STAGE_COLS).coalesce(2)
                 .write.jdbc(url, "stage_rows", mode="append", properties={**props, "batchsize": "5000"}))
        result = sql_value(spark, url, props, "SELECT load_batch(?, ?::bigint, ?::integer)",
                           [RUN_NAME, batch_id, LATE_THRESHOLD_S])
        took = (dt.datetime.now(dt.timezone.utc) - started).total_seconds()
        print(f"{started:%Y-%m-%d %H:%M:%S} UTC batch {batch_id}: {result} ({took:.1f} s)", flush=True)
    return load


def main():
    url, props = pg_settings()
    stop_file = f"{CHECKPOINTS}/STOP_{RUN_NAME}"            # run.sh stop creates it
    if os.path.exists(stop_file):                           # a stop request left from an earlier run
        os.remove(stop_file)
    spark = (SparkSession.builder.appName(f"kloudkart_{RUN_NAME}")
             .config("spark.sql.session.timeZone", "UTC")          # all times in UTC (= Ghana time)
             .config("spark.sql.shuffle.partitions", "2")          # no shuffles here; 2 CPUs
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    files = (spark.readStream.format("text")
             .option("wholetext", True)                            # one row per file: line numbers, no lost header
             .option("pathGlobFilter", "events_*.csv")
             .option("maxFilesPerTrigger", MAX_FILES)
             .load(LANDING)
             .select("value", "_metadata"))
    query = (parse(files).writeStream
             .foreachBatch(make_loader(spark, url, props))
             .option("checkpointLocation", f"{CHECKPOINTS}/{RUN_NAME}")
             .trigger(processingTime=TRIGGER)
             .queryName(RUN_NAME)
             .start())
    print(f"streaming {LANDING} -> PostgreSQL as run '{RUN_NAME}', trigger {TRIGGER}, "
          f"checkpoint {CHECKPOINTS}/{RUN_NAME}", flush=True)
    while query.isActive:
        if os.path.exists(stop_file):
            print("stop requested: finishing the current batch, then stopping", flush=True)
            query.stop()                                    # waits for the batch in progress
            os.remove(stop_file)
            break
        query.awaitTermination(5)


if __name__ == "__main__":
    main()