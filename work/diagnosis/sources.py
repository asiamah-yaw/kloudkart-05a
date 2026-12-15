"""Where the diagnosis reads its data, and the views several leads share.

Sources reads every raw export once, through kloudkart.raw, so every lead uses
the same explicit schemas and the same contract check. The helpers below are
used by leads in more than one module; anything used by one module only lives
in that module.
"""
from pyspark.sql import functions as F

from kloudkart import raw, schemas

# The period the diagnosis looks at: the order exports cover 2024-10-01 to
# 2026-09-30 (E-030), so that is taken as the two years Nana asked about.
# Start is inclusive, end exclusive. This is an investigation parameter: the
# window the cleaning pipeline keeps is a decision still to be recorded.
WINDOW_START = "2024-10-01 00:00:00"
WINDOW_END = "2026-10-01 00:00:00"

# How timestamps are printed in reports.
TIME_FORMAT = "yyyy-MM-dd HH:mm:ss"


class Sources:
    """Every raw source, read once through kloudkart.raw, plus a few shared views."""

    def __init__(self, spark, root):
        clicks = raw.read_clickstream(spark, root)
        orders = raw.read_orders(spark, root)
        self.old = clicks["CLICKSTREAM_OLD"]
        self.new = clicks["CLICKSTREAM_NEW"]
        self.v1 = orders["ORDERS_V1"]
        self.v2 = orders["ORDERS_V2"]
        self.products = raw.read_products(spark, root)
        self.promotions = raw.read_promotions(spark, root).drop(schemas.CORRUPT_RECORD)
        self.corrections = raw.read_corrections(spark, root).drop(schemas.CORRUPT_RECORD)
        # Both order versions as one frame, so a test sees every export.
        # customer_id becomes text in both; customer_num is its number in both
        # (V2's "C0000123" gives 123; anything not shaped C + digits gives null).
        self.lines = (
            self.v1.withColumn("version", F.lit("V1"))
            .withColumn("customer_num", F.col("customer_id"))
            .withColumn("customer_id", F.col("customer_id").cast("string"))
            .unionByName(
                self.v2.withColumn("version", F.lit("V2"))
                .withColumn("customer_num",
                            F.expr("try_cast(regexp_extract(customer_id, '^C([0-9]+)$', 1) AS BIGINT)"))
            )
        )
        self._first_lines = None
        self._purchases = None

    def clickstreams(self):
        """(name, frame, folder columns, expression naming the folder a row landed in)."""
        return [
            ("CLICKSTREAM_OLD", self.old, ["year", "month"], F.format_string("%d-%02d", "year", "month")),
            ("CLICKSTREAM_NEW", self.new, ["ingest_date"], F.col("ingest_date").cast("string")),
        ]

    def first_lines(self):
        """One row per order, from its line 1: version, customer number, time, channel."""
        if self._first_lines is None:
            self._first_lines = (
                self.lines.filter("line_no = 1").groupBy("order_id").agg(
                    F.min("version").alias("order_version"),
                    F.min("customer_num").alias("order_customer"),
                    F.min("order_ts").alias("order_ts"),
                    F.min("channel").alias("channel"),
                ).cache()
            )
        return self._first_lines

    def purchase_events(self):
        """Every purchase event from both systems, event time as UTC."""
        old = self.old.filter("event_type = 'purchase'").select(
            F.lit("CLICKSTREAM_OLD").alias("source"), "order_id",
            F.col("customer_id").alias("event_customer"),
            F.col("event_ts").cast("timestamp").alias("event_ts"), "device", "city")
        new = self.new.filter("event_type = 'purchase'").select(
            F.lit("CLICKSTREAM_NEW").alias("source"), "order_id",
            F.col("customer_id").alias("event_customer"), "event_ts", "device", "city")
        return old.unionByName(new)

    def purchases(self):
        """Purchase events joined to line 1 of their order (order columns null if not found)."""
        if self._purchases is None:
            self._purchases = self.purchase_events().join(self.first_lines(), "order_id", "left").cache()
        return self._purchases


def differing_columns(report, frame, key, columns, repeated):
    """For keys whose copies differ: in how many keys does each column take more than one value?"""
    per_key = (
        frame.join(repeated.select(*key), key, "left_semi")
        .groupBy(*key)
        .agg(*[(F.size(F.collect_set(F.xxhash64(c))) > 1).cast("long").alias(c) for c in columns])
    )
    sums = per_key.agg(*[F.sum(c).alias(c) for c in columns]).first()
    report.line("  columns that differ between copies (number of repeated keys):")
    for c in columns:
        if sums[c]:
            report.line(f"    {c:<20} {sums[c]:>12,}")


def promo_placement(s):
    """Order lines with a calendar promo code, with that promotion's details and window.

    "where" says if order_ts is inside the window (start inclusive, end
    exclusive), before its start, or after its end. Lines with a code that is
    not in the calendar (FREEGIFT) are not included.
    """
    promos = s.promotions.select(
        "promo_code", F.col("category").alias("promo_category"), "hero_product_id", "discount_pct",
        "starts_at_local", "ends_at_local")
    in_window = (F.col("order_ts") >= F.col("starts_at_local")) & (F.col("order_ts") < F.col("ends_at_local"))
    return (
        s.lines.filter(F.col("promo_code").isNotNull())
        .select("order_id", "line_no", "version", "promo_code", "order_ts", "product_id",
                "quantity", "unit_price_ghs", "discount_ghs")
        .join(promos, "promo_code")
        .withColumn("where", F.when(in_window, "inside window")
                    .when(F.col("order_ts") < F.col("starts_at_local"), "before start")
                    .otherwise("after end"))
    )


def purchase_gap_groups(s):
    """Purchase events with their order, grouped by minutes from the event to the order's time.

    on time: 0 to -2 minutes; one hour: -58 to -62 minutes; other: anything else.
    Defined once here so leads 18 and 24 use exactly the same groups.
    """
    gap = F.round((F.unix_timestamp("event_ts") - F.unix_timestamp(F.col("order_ts").cast("timestamp"))) / 60)
    return (
        s.purchases().filter(F.col("order_ts").isNotNull())
        .withColumn("gap_group", F.when(gap.between(-2, 0), "on time")
                    .when(gap.between(-62, -58), "one hour").otherwise("other"))
    )
