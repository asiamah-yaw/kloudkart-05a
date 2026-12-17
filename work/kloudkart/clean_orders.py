"""Raw order lines (both export versions) to curated order lines, plus the rows that leave.

Pure transforms, like clean_events.py, so the full rebuild and the one-month
reprocess clean the same way (DR-30). Decisions applied, in order: DR-21
customer_id as a number; DR-18 the newest export of each line wins; DR-20 app
order times corrected from their purchase events; DR-23 the two-year window;
DR-24 status_settled; DR-25 is_bulk_account.

reuse=True keeps the ranked lines and the time-corrected lines once computed
(localCheckpoint), so the curated rows and the rejected rows are both taken
from one computation instead of Spark running it once for each (E-054). The
one-month reprocess uses it; the full rebuild does not.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from kloudkart import rejects, rules

SOURCE = "order_lines"

# The columns of a line as read, in one layout: what a rejected line keeps.
READ_COLUMNS = ["order_id", "line_no", "customer_id", "product_id", "quantity", "unit_price_ghs",
                "discount_ghs", "promo_code", "order_ts_recorded", "channel", "city", "status",
                "exported_at", "export_date", "source_version", "source_file"]

# The curated order_lines table, in this column order.
COLUMNS = ["order_id", "line_no", "customer_id", "product_id", "quantity", "unit_price_ghs",
           "discount_ghs", "promo_code", "order_ts", "order_ts_recorded", "time_corrected",
           "channel", "city", "status", "status_settled", "is_bulk_account",
           "exported_at", "export_date", "source_version", "source_file"]


def _key():
    """A rejected line's key: order_id:line_no."""
    return F.concat_ws(":", F.col("order_id"), F.col("line_no").cast("string"))


def unify(v1, v2):
    """Both export versions in one layout; customer_id a number in both (DR-21), times as UTC (DR-14)."""
    def layout(frame, customer_id, version):
        return frame.select(
            "order_id", "line_no", customer_id.alias("customer_id"), "product_id", "quantity",
            "unit_price_ghs", "discount_ghs", "promo_code",
            F.col("order_ts").cast("timestamp").alias("order_ts_recorded"),
            "channel", "city", "status",
            F.col("exported_at").cast("timestamp").alias("exported_at"), "export_date",
            F.lit(version).alias("source_version"),
            F.col("_metadata.file_name").alias("source_file"),
        )
    v2_customer_id = F.expr("try_cast(regexp_extract(customer_id, '^C([0-9]+)$', 1) AS BIGINT)")
    return layout(v1, F.col("customer_id"), "V1").unionByName(layout(v2, v2_customer_id, "V2"))


def purchase_times(events):
    """The time of each order's purchase event, from the curated (already deduplicated) events."""
    return (events.filter(F.col("event_type") == "purchase")
            .groupBy("order_id").agg(F.min("event_ts").alias("purchase_ts")))


def clean(v1, v2, events, run_id, reuse=False):
    """(curated order lines, rejected rows) from the two raw order versions and the curated events."""
    lines = unify(v1, v2)

    # DR-18: when a line is in more than one export, the newest export wins.
    newest_first = Window.partitionBy("order_id", "line_no").orderBy(F.desc("exported_at"), F.desc("source_file"))
    ranked = lines.withColumn("_copy", F.row_number().over(newest_first))
    if reuse:
        ranked = ranked.localCheckpoint()
    superseded = ranked.filter(F.col("_copy") > 1)
    kept = ranked.filter(F.col("_copy") == 1).drop("_copy")

    # DR-20: a purchase event 58 to 62 minutes before order_ts means the order was stamped late.
    low, high = rules.APP_SHIFT_GAP_MINUTES
    gap_minutes = F.round((F.unix_timestamp("purchase_ts") - F.unix_timestamp("order_ts_recorded")) / 60)
    timed = (
        kept.join(purchase_times(events), "order_id", "left")
        .withColumn("time_corrected", F.coalesce(gap_minutes.between(-high, -low), F.lit(False)))
        .withColumn("order_ts", F.when(F.col("time_corrected"),
                                       F.col("order_ts_recorded") - F.expr(f"INTERVAL {rules.APP_SHIFT_HOURS} HOURS"))
                    .otherwise(F.col("order_ts_recorded")))
    )
    if reuse:
        timed = timed.localCheckpoint()

    # DR-23: the two years, on the corrected (real) order time.
    start = F.lit(rules.WINDOW_START).cast("timestamp")
    end = F.lit(rules.WINDOW_END).cast("timestamp")
    inside = (F.col("order_ts") >= start) & (F.col("order_ts") < end)

    # DR-24: a pending line exported fewer than 7 days after its order has not settled.
    unsettled = ((F.col("status") == "pending")
                 & (F.datediff("export_date", F.to_date("order_ts")) < rules.SETTLED_AFTER_DAYS))
    curated = (
        timed.filter(inside)
        .withColumn("status_settled", ~unsettled)
        .withColumn("is_bulk_account", F.coalesce(F.col("customer_id") == rules.BULK_ACCOUNT, F.lit(False)))  # DR-25
        .select(*COLUMNS)
    )
    rejected = (
        rejects.rows(superseded, SOURCE, "superseded_by_newer_export", _key(), run_id, READ_COLUMNS)
        .unionByName(rejects.rows(timed.filter(~inside), SOURCE, "outside_window", _key(), run_id, READ_COLUMNS))
    )
    return curated, rejected
