"""Raw clickstream (old and new storefront) to curated events, plus the rows that leave.

Pure transforms: nothing here reads or writes a table, so the full rebuild and
the one-month reprocess run exactly the same cleaning (DR-30). Decisions
applied, in order: DR-21 one vocabulary, DR-22 guests null, DR-23 the
two-year window, DR-19 one row per event_id (the first copy to arrive kept).

reuse=True keeps the ranked events once computed (localCheckpoint), so the
curated rows and the rejected rows are both taken from one de-duplication
instead of Spark running it once for each (E-054). The one-month reprocess
uses it; the full rebuild does not (its rejected rows are counted back from
the table it writes).
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from kloudkart import rejects, rules, schemas

SOURCE = "events"

# The curated events table, in this column order.
COLUMNS = ["event_id", "session_id", "customer_id", "product_id", "event_type", "event_ts", "price_ghs",
           "device", "city", "referrer", "order_id", "app_version",
           "source_system", "source_folder", "source_file"]


def _event_type():
    """DR-21: old storefront names mapped to the new storefront's; other names unchanged."""
    renamed = F.col("event_type")
    for old_name, new_name in rules.EVENT_TYPE_NAMES.items():
        renamed = F.when(F.col("event_type") == old_name, F.lit(new_name)).otherwise(renamed)
    return renamed


def from_old(old):
    """Old storefront rows in the curated layout, plus arrived_on (when their folder was written)."""
    return old.select(
        "event_id", "session_id", "customer_id", "product_id",
        _event_type().alias("event_type"),
        F.col("event_ts").cast("timestamp").alias("event_ts"),  # stored without a zone: UTC (DR-14)
        F.round("price_ghs", 2).cast(schemas.MONEY).alias("price_ghs"),
        "device", "city", "referrer", "order_id",
        F.lit(None).cast("string").alias("app_version"),
        F.lit("old").alias("source_system"),
        F.format_string("year=%d/month=%02d", "year", "month").alias("source_folder"),
        F.col("_metadata.file_name").alias("source_file"),
        F.make_date("year", "month", F.lit(1)).alias("arrived_on"),
    )


def from_new(new):
    """New storefront rows in the curated layout, plus arrived_on (their ingest_date folder)."""
    guest = F.col("customer_id") == rules.NEW_STOREFRONT_GUEST_ID
    return new.select(
        "event_id", "session_id",
        F.when(guest, F.lit(None).cast("long")).otherwise(F.col("customer_id")).alias("customer_id"),
        "product_id", "event_type", "event_ts",
        (F.col("price_pesewas").cast("decimal(14,0)") / rules.PESEWAS_PER_CEDI).cast(schemas.MONEY)
        .alias("price_ghs"),
        "device", "city", "referrer", "order_id", "app_version",
        F.lit("new").alias("source_system"),
        F.concat(F.lit("ingest_date="), F.col("ingest_date").cast("string")).alias("source_folder"),
        F.col("_metadata.file_name").alias("source_file"),
        F.col("ingest_date").alias("arrived_on"),
    )


def clean_rows(events, run_id, reuse=False):
    """(curated events, rejected rows) from events already in the curated layout (from_old, from_new)."""
    start = F.lit(rules.WINDOW_START).cast("timestamp")
    end = F.lit(rules.WINDOW_END).cast("timestamp")
    inside = (F.col("event_ts") >= start) & (F.col("event_ts") < end)
    # DR-19: the copy that arrived first wins; folder then file name break ties, so the
    # same input always keeps the same copy.
    first_to_arrive = Window.partitionBy("event_id").orderBy("arrived_on", "source_folder", "source_file")
    ranked = events.filter(inside).withColumn("_copy", F.row_number().over(first_to_arrive))
    if reuse:
        ranked = ranked.localCheckpoint()
    curated = ranked.filter(F.col("_copy") == 1).select(*COLUMNS)
    rejected = (
        rejects.rows(events.filter(~inside), SOURCE, "outside_window", F.col("event_id"), run_id, COLUMNS)
        .unionByName(rejects.rows(ranked.filter(F.col("_copy") > 1), SOURCE, "duplicate_event",
                                  F.col("event_id"), run_id, COLUMNS))
    )
    return curated, rejected


def clean(old, new, run_id):
    """(curated events, rejected rows) from the two raw clickstream frames."""
    return clean_rows(from_old(old).unionByName(from_new(new)), run_id)
