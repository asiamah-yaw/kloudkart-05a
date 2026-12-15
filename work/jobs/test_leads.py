"""Test every diagnosis lead from the value profile with an exact number.

profile_values.py showed patterns, some of them estimates. Each lead here is
one exact test that turns "this looks wrong" into a number that can be quoted
as evidence, or into proof that it is not a problem. A lead is not a finding
until its test has run on the history dataset.

Leads (numbering follows the diagnosis leads list):
   1  order lines delivered in more than one export
   2  repeated event_ids in the clickstream
   3  prices against the product list price (which unit is each column in?)
   5  how shoppers who are not logged in are recorded
   6  customer_id formats, and whether purchase events match their orders
   7  corrections that cannot find their order line
   8  corrections repeated for the same order line
   9  promo codes and discounts by channel and month
  10  where the old and new systems meet
  11  how late events arrive
  12  events and orders outside the two-year window
  13  time zones: purchase events against their orders' times
  14  discounts, quantities and zero prices
  15  products: duplicates, unknown ids, sales before launch
  16  missing values that follow a rule (the "not a problem" proofs)
  17  the promotions calendar against the order lines
Follow-ups, written after leads 1-17 ran on the history:
  18  which orders are stamped one hour after their purchase event (13, 17)
  19  the near-empty clickstream days at the handover (10)
  20  order lines dated before their product's launch (15)
  21  statuses in the re-sent export (1)
  22  promo lines with no discount (9)
  23  order lines with large quantities (14)
Checks before writing cleaning rules, written after leads 18-23 ran:
  24  app shift dates and coverage, shift direction, the bulk customer,
      Finance's correction amounts (18, 23, 7)
Lead 4 (renamed event types) is fully shown by profile_values.

It only reads the exports, through kloudkart.raw, with built-in functions.

Run every lead, or only some with --leads:
    docker compose exec spark spark-submit /home/jovyan/work/jobs/test_leads.py --dataset history
    docker compose exec spark spark-submit /home/jovyan/work/jobs/test_leads.py --dataset dev --leads 1,7
A full run saves work/reports/test_leads_<dataset>.txt; a run of some leads
saves work/reports/test_leads_only_<numbers>_<dataset>.txt.
"""
import argparse
import time

from pyspark.sql import Window
from pyspark.sql import functions as F

from kloudkart import config, raw, schemas
from kloudkart.reports import Report
from kloudkart.session import get_spark

# The order exports cover 2024-10-01 to 2026-09-30 (profile_values), so that is
# taken as the two years Nana asked about. Start is inclusive, end exclusive.
WINDOW_START = "2024-10-01 00:00:00"
WINDOW_END = "2026-10-01 00:00:00"

# Days either side of where profile_values showed the old system handing over.
EVENT_HANDOVER_DAYS = ("2025-07-08", "2025-07-17")
ORDER_HANDOVER_DAYS = ("2025-06-28", "2025-07-04")

# The days around the near-empty clickstream days lead 10 found (2025-07-12, 2025-07-13).
HANDOVER_GAP_DAYS = ("2025-07-10", "2025-07-15")

# The two exports lead 1 found sharing every repeated order line.
RESENT_EXPORTS = ("2025-12-02", "2026-01-05")

# The three channels profile_values found in both order versions.
CHANNELS = ("app", "web", "whatsapp")

# The values of an order line that should be identical in every copy of it.
# customer_num (the number in both versions) is used, not customer_id, whose
# format differs between versions.
LINE_VALUES = ["customer_num", "product_id", "quantity", "unit_price_ghs", "discount_ghs",
               "promo_code", "order_ts", "channel", "city", "status"]

TIME_FORMAT = "yyyy-MM-dd HH:mm:ss"


# ---------------------------------------------------------------- printing

def fmt(value):
    return "null" if value is None else str(value)


def table(report, frame, limit=None):
    """Print a small result as an aligned table. It is collected, so keep it small."""
    rows = (frame.limit(limit) if limit else frame).collect()
    columns = frame.columns
    widths = [max([len(c)] + [len(fmt(row[c])) for row in rows]) for c in columns]
    report.line("    " + "  ".join(c.ljust(w) for c, w in zip(columns, widths)))
    for row in rows:
        cells = []
        for c, w in zip(columns, widths):
            text = fmt(row[c])
            cells.append(text.rjust(w) if isinstance(row[c], (int, float)) else text.ljust(w))
        report.line("    " + "  ".join(cells))
    if not rows:
        report.line("    (no rows)")


def number(report, label, value):
    report.line(f"  {label:<64} {value:>14,}")


# ---------------------------------------------------------------- sources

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


# ---------------------------------------------------------------- leads

def lead_01_order_lines_in_several_exports(report, s):
    """Order lines delivered in more than one export: how many, and are the copies identical?"""
    copies = (
        s.lines.groupBy("order_id", "line_no")
        .agg(
            F.count(F.lit(1)).alias("copies"),
            F.size(F.collect_set("export_date")).alias("exports"),
            F.concat_ws(" + ", F.array_sort(F.collect_set(F.col("export_date").cast("string")))).alias("exports_list"),
            F.size(F.collect_set(F.xxhash64(*LINE_VALUES))).alias("versions"),
        )
        .filter("copies > 1")
        .cache()
    )
    stats = copies.agg(
        F.count(F.lit(1)).alias("keys"),
        F.sum(F.col("copies") - 1).alias("extra"),
        F.sum((F.col("copies") > F.col("exports")).cast("long")).alias("same_export"),
        F.sum((F.col("versions") > 1).cast("long")).alias("differ"),
    ).first()
    number(report, "order lines in all exports", s.lines.count())
    number(report, "(order_id, line_no) delivered more than once", stats["keys"])
    number(report, "extra rows those repeats add", stats["extra"] or 0)
    number(report, "repeated inside one single export", stats["same_export"] or 0)
    number(report, "repeated with different values between the copies", stats["differ"] or 0)
    report.line("\n  repeated order lines by the exports they appear in:")
    table(report, copies.groupBy("exports_list").agg(
        F.count(F.lit(1)).alias("order_lines"),
        F.sum(F.col("copies") - 1).alias("extra_rows"),
    ).orderBy(F.desc("order_lines")), limit=20)
    if stats["differ"]:
        differing_columns(report, s.lines, ["order_id", "line_no"], LINE_VALUES, copies.filter("versions > 1"))
    copies.unpersist()


def lead_02_repeated_event_ids(report, s):
    """Repeated event_ids: how many, are the copies identical, did they land in different folders?"""
    for name, frame, folder_columns, folder in s.clickstreams():
        values = [c for c in frame.columns if c not in folder_columns and c != "event_id"]
        repeated = (
            frame.groupBy("event_id").agg(
                F.count(F.lit(1)).alias("copies"),
                F.size(F.collect_set(F.xxhash64(*values))).alias("versions"),
                F.size(F.collect_set(folder)).alias("folders"),
            )
            .filter("copies > 1")
            .cache()
        )
        stats = repeated.agg(
            F.count(F.lit(1)).alias("ids"),
            F.sum(F.col("copies") - 1).alias("extra"),
            F.sum((F.col("versions") > 1).cast("long")).alias("differ"),
            F.sum((F.col("folders") > 1).cast("long")).alias("folders"),
        ).first()
        rows = frame.count()
        extra = stats["extra"] or 0
        report.line(f"\n  {name}:")
        number(report, "rows", rows)
        number(report, "distinct event_ids (exact)", rows - extra)
        number(report, "event_ids that appear more than once", stats["ids"])
        number(report, "extra rows those repeats add", extra)
        number(report, "repeated ids whose copies have different values", stats["differ"] or 0)
        number(report, "repeated ids whose copies sit in different folders", stats["folders"] or 0)
        report.line("  event_ids by number of copies:")
        table(report, repeated.groupBy("copies").agg(F.count(F.lit(1)).alias("event_ids")).orderBy("copies"))
        report.line("  rows sharing an event_id, by event_type:")
        table(report, frame.join(repeated.select("event_id"), "event_id", "left_semi")
              .groupBy("event_type").count().orderBy(F.desc("count")))
        if stats["differ"]:
            differing_columns(report, frame, ["event_id"], values, repeated.filter("versions > 1"))
        repeated.unpersist()


def lead_03_prices(report, s):
    """Prices against the product list price: which unit is each price column really in?"""
    catalogue = F.broadcast(s.products.select("product_id", "list_price_ghs"))
    checks = [
        ("CLICKSTREAM_OLD", s.old, "price_ghs", "cedis", "event_ts", []),
        ("CLICKSTREAM_NEW", s.new, "price_pesewas", "pesewas", "event_ts", []),
        ("ORDERS, both versions", s.lines, "unit_price_ghs", "cedis", "order_ts", ["version"]),
    ]
    for name, frame, column, unit, when, groups in checks:
        price = F.round(F.col(column), 2).cast("decimal(16,2)")
        listed = F.col("list_price_ghs")
        in_ghs = price / 100 if unit == "pesewas" else price
        if unit == "pesewas":
            wrong_unit, wrong_label = price == listed, "holds cedis, not pesewas"
        else:
            wrong_unit, wrong_label = price == listed * 100, "holds pesewas, not cedis"
        result = (
            F.when(listed.isNull(), "product not in catalogue")
            .when(price == 0, "zero")
            .when(in_ghs == listed, "equals list price")
            .when(wrong_unit, wrong_label)
            .when(in_ghs < listed, "below list price")
            .otherwise("above list price")
        )
        summary = (
            frame.filter(F.col(column).isNotNull())
            .join(catalogue, "product_id", "left")
            .groupBy(*groups,
                     result.alias("result"),
                     F.round(in_ghs / listed, 2).cast("double").alias("ratio"),
                     F.date_format(when, "yyyy-MM").alias("month"))
            .count()
            .cache()
        )
        report.line(f"\n  {name}: {column} (documented as {unit})")
        table(report, summary.groupBy(*groups, "result").agg(F.sum("count").alias("rows"))
              .orderBy(*groups, F.desc("rows")))
        report.line("  most common price / list price ratios where they differ:")
        table(report, summary.filter(F.col("result").isin("below list price", "above list price"))
              .groupBy(*groups, "ratio").agg(F.sum("count").alias("rows"))
              .orderBy(F.desc("rows")), limit=10)
        report.line(f"  rows where {column} {wrong_label}, by month:")
        table(report, summary.filter(F.col("result") == wrong_label)
              .groupBy(*groups, "month").agg(F.sum("count").alias("rows")).orderBy(*groups, "month"))
        summary.unpersist()


def lead_05_guests(report, s):
    """Shoppers who are not logged in: how each source records them."""
    for name, frame in (("CLICKSTREAM_OLD", s.old), ("CLICKSTREAM_NEW", s.new)):
        report.line(f"\n  {name}, by event_type:")
        table(report, frame.groupBy("event_type").agg(
            F.count(F.lit(1)).alias("rows"),
            F.sum(F.col("customer_id").isNull().cast("long")).alias("customer_null"),
            F.sum((F.col("customer_id") == 0).cast("long")).alias("customer_0"),
        ).withColumn("null_or_0_pct",
                     F.round(100 * (F.col("customer_null") + F.col("customer_0")) / F.col("rows"), 2))
              .orderBy("event_type"))
    report.line("\n  ORDERS, by version:")
    table(report, s.lines.groupBy("version").agg(
        F.count(F.lit(1)).alias("lines"),
        F.sum(F.col("customer_num").isNull().cast("long")).alias("customer_null_or_bad"),
        F.sum((F.col("customer_num") == 0).cast("long")).alias("customer_0"),
    ).orderBy("version"))


def lead_06_customers(report, s):
    """customer_id formats, and whether each purchase event names the same customer as its order."""
    number(report, "ORDERS_V2 customer_id not shaped C + 7 digits",
           s.v2.filter(~F.col("customer_id").rlike("^C[0-9]{7}$")).count())
    v1 = s.lines.filter("version = 'V1'").select("customer_num").distinct()
    v2 = s.lines.filter("version = 'V2'").select("customer_num").distinct()
    number(report, "distinct customers in ORDERS_V1", v1.count())
    number(report, "distinct customers in ORDERS_V2", v2.count())
    number(report, "customers in both (V2 number equals V1 number)", v1.join(v2, "customer_num").count())
    report.line("\n  purchase events joined to line 1 of their order:")
    result = (
        F.when(F.col("order_version").isNull(), "order in no export")
        .when(F.col("event_customer").isNull(), "event has no customer")
        .when(F.col("event_customer") == 0, "event customer is 0")
        .when(F.col("event_customer") == F.col("order_customer"), "same customer")
        .otherwise("different customer")
    )
    table(report, s.purchases().groupBy("source", "order_version", result.alias("result")).count()
          .orderBy("source", "order_version", F.desc("count")))
    report.line("\n  orders with no purchase event, by order version and channel:")
    table(report, s.first_lines().join(s.purchase_events(), "order_id", "left_anti")
          .groupBy("order_version", "channel").count().orderBy("order_version", "channel"))


def lead_07_corrections_matching(report, s):
    """Finance's corrections: does each one find the order line it corrects?"""
    lines = s.lines.select("order_id", "line_no").distinct().withColumn("line_found", F.lit(True))
    orders = s.lines.select("order_id").distinct().withColumn("order_found", F.lit(True))
    matched = (
        s.corrections.join(lines, ["order_id", "line_no"], "left")
        .join(orders, "order_id", "left")
        .withColumn("result", F.when(F.col("line_found"), "matches an order line")
                    .when(F.col("order_found"), "order exists, line_no does not")
                    .otherwise("order_id in no export"))
        .cache()
    )
    number(report, "correction rows", matched.count())
    table(report, matched.groupBy("result").count().orderBy(F.desc("count")))
    report.line("  by length of order_id:")
    table(report, matched.groupBy(F.length("order_id").alias("id_length"), "result").count()
          .orderBy("id_length", "result"))
    report.line("  examples that match no order line:")
    table(report, matched.filter(F.col("result") != "matches an order line")
          .select("order_id", "line_no", "correct_discount_ghs", "reason", "result")
          .orderBy("order_id", "line_no"), limit=15)
    matched.unpersist()


def lead_08_repeated_corrections(report, s):
    """Corrections repeated for the same order line: how many, and do they disagree?"""
    key = ["order_id", "line_no"]
    repeated = (
        s.corrections.groupBy(*key).agg(
            F.count(F.lit(1)).alias("copies"),
            F.size(F.collect_set("correct_discount_ghs")).alias("amounts"),
            F.size(F.collect_set("reason")).alias("reasons"),
        )
        .filter("copies > 1")
        .cache()
    )
    stats = repeated.agg(
        F.count(F.lit(1)).alias("keys"),
        F.sum(F.col("copies") - 1).alias("extra"),
        F.sum((F.col("amounts") > 1).cast("long")).alias("amounts"),
        F.sum((F.col("reasons") > 1).cast("long")).alias("reasons"),
    ).first()
    number(report, "distinct (order_id, line_no) corrected", s.corrections.select(*key).distinct().count())
    number(report, "(order_id, line_no) with more than one correction", stats["keys"])
    number(report, "extra correction rows", stats["extra"] or 0)
    number(report, "repeated lines with different amounts", stats["amounts"] or 0)
    number(report, "repeated lines with different reasons", stats["reasons"] or 0)
    report.line("  examples of repeated lines that disagree:")
    table(report, s.corrections.join(repeated.filter("amounts > 1 or reasons > 1").select(*key), key, "left_semi")
          .orderBy(*key, "correct_discount_ghs"), limit=20)
    report.line("  every reason, in full:")
    table(report, s.corrections.groupBy("reason").count().orderBy(F.desc("count")))
    repeated.unpersist()


def lead_09_discounts_by_channel(report, s):
    """Promo codes and discounts by channel and month: is a discount missing on one channel?"""
    lines = (s.lines.withColumn("has_promo", F.col("promo_code").isNotNull())
             .withColumn("has_discount", F.col("discount_ghs") > 0))
    table(report, lines.groupBy("version", "channel").agg(
        F.count(F.lit(1)).alias("lines"),
        F.sum(F.col("has_promo").cast("long")).alias("promo"),
        F.sum((F.col("has_promo") & ~F.col("has_discount")).cast("long")).alias("promo_no_discount"),
        F.sum((~F.col("has_promo") & F.col("has_discount")).cast("long")).alias("discount_no_promo"),
    ).withColumn("promo_pct", F.round(100 * F.col("promo") / F.col("lines"), 2)).orderBy("version", "channel"))
    report.line("\n  by month: share of lines with a promo code, and promo lines with no discount:")
    aggregates = []
    for channel in CHANNELS:
        aggregates.append(F.round(100 * F.avg(F.when(F.col("channel") == channel, F.col("has_promo").cast("int"))), 2)
                          .alias(f"{channel}_promo_pct"))
    for channel in CHANNELS:
        aggregates.append(F.sum(F.when((F.col("channel") == channel) & F.col("has_promo") & ~F.col("has_discount"), 1)
                                .otherwise(0)).alias(f"{channel}_promo_no_disc"))
    table(report, lines.groupBy(F.date_format("order_ts", "yyyy-MM").alias("month")).agg(*aggregates).orderBy("month"))
    report.line("\n  the order lines Finance corrected:")
    corrected = s.corrections.select("order_id", "line_no").join(lines, ["order_id", "line_no"])
    table(report, corrected.groupBy("version", "channel", "has_promo", "has_discount").agg(
        F.countDistinct("order_id", "line_no").alias("corrected_lines"),
        F.min("order_ts").alias("first_order"),
        F.max("order_ts").alias("last_order"),
    ).orderBy("version", "channel", "has_promo", "has_discount"))


def lead_10_handover(report, s):
    """Where the old and new systems meet: a gap, an overlap or a clean handover?"""
    events = (s.old.select(F.to_date("event_ts").alias("day"), F.lit("old").alias("system"))
              .unionByName(s.new.select(F.to_date("event_ts").alias("day"), F.lit("new").alias("system"))))
    report.line("  events per day, by system:")
    table(report, events.filter(F.col("day").between(*EVENT_HANDOVER_DAYS)).groupBy("day").agg(
        F.sum((F.col("system") == "old").cast("long")).alias("old_events"),
        F.sum((F.col("system") == "new").cast("long")).alias("new_events"),
    ).orderBy("day"))
    report.line("  order lines per day, by version:")
    table(report, s.lines.withColumn("day", F.to_date("order_ts"))
          .filter(F.col("day").between(*ORDER_HANDOVER_DAYS)).groupBy("day").agg(
        F.sum((F.col("version") == "V1").cast("long")).alias("v1_lines"),
        F.sum((F.col("version") == "V2").cast("long")).alias("v2_lines"),
    ).orderBy("day"))
    number(report, "order_ids found in both V1 and V2",
           s.lines.groupBy("order_id").agg(F.countDistinct("version").alias("versions"))
           .filter("versions > 1").count())


def lead_11_late_events(report, s):
    """How late events arrive: time between when an event happened and the folder it landed in."""
    lag = F.datediff("ingest_date", F.to_date("event_ts"))
    bucket = (F.when(lag < 0, "landed before it happened").when(lag == 0, "same day").when(lag == 1, "1 day")
              .when(lag == 2, "2 days").when(lag <= 7, "3-7 days").when(lag <= 31, "8-31 days")
              .otherwise("32+ days"))
    report.line("  CLICKSTREAM_NEW, days from event to ingest_date folder:")
    table(report, s.new.groupBy(bucket.alias("lag")).agg(
        F.count(F.lit(1)).alias("rows"), F.min(lag).alias("from_days"), F.max(lag).alias("to_days"),
    ).orderBy("from_days"))
    months_late = (F.col("year") * 12 + F.col("month")) - (F.year("event_ts") * 12 + F.month("event_ts"))
    report.line("  CLICKSTREAM_OLD, months from event to year/month folder:")
    table(report, s.old.groupBy(months_late.alias("months_late")).count().orderBy("months_late"))
    report.line("  CLICKSTREAM_OLD late rows, days before the end of the month they happened in:")
    table(report, s.old.filter(months_late > 0)
          .groupBy(F.datediff(F.last_day("event_ts"), F.to_date("event_ts")).alias("days_before_month_end"))
          .count().orderBy("days_before_month_end"))


def lead_12_outside_window(report, s):
    """Events and orders outside the two-year window."""
    report.line(f"  window: from {WINDOW_START} (inclusive) to {WINDOW_END} (exclusive)")
    start_ntz = F.lit(WINDOW_START).cast("timestamp_ntz")
    end_ntz = F.lit(WINDOW_END).cast("timestamp_ntz")
    end_utc = F.lit(WINDOW_END).cast("timestamp")
    report.line("  CLICKSTREAM_OLD before the window:")
    table(report, s.old.filter(F.col("event_ts") < start_ntz).groupBy(
        F.format_string("year=%d/month=%02d", "year", "month").alias("folder"), "event_type").agg(
        F.count(F.lit(1)).alias("rows"), F.min("event_ts").alias("first"), F.max("event_ts").alias("last"),
    ).orderBy("folder", "event_type"))
    report.line("  CLICKSTREAM_NEW after the window:")
    table(report, s.new.filter(F.col("event_ts") >= end_utc).groupBy("ingest_date", "event_type").agg(
        F.count(F.lit(1)).alias("rows"), F.min("event_ts").alias("first"), F.max("event_ts").alias("last"),
    ).orderBy("ingest_date", "event_type"))
    report.line("  order lines outside the window:")
    table(report, s.lines.filter((F.col("order_ts") < start_ntz) | (F.col("order_ts") >= end_ntz))
          .groupBy("version").count().orderBy("version"))


def lead_13_time_zones(report, s):
    """Time zones: does each purchase event happen at the same time as its order?"""
    gap = F.round((F.unix_timestamp("event_ts") - F.unix_timestamp(F.col("order_ts").cast("timestamp"))) / 60)
    gaps = (s.purchases().filter(F.col("order_ts").isNotNull())
            .groupBy("source", "order_version", gap.cast("long").alias("gap_minutes")).count().cache())
    report.line("  minutes from a purchase event to its order's order_ts (both read as UTC), summary:")
    table(report, gaps.groupBy("source", "order_version").agg(
        F.sum("count").alias("purchases"),
        F.min("gap_minutes").alias("min_gap"),
        F.max("gap_minutes").alias("max_gap"),
        F.round(100 * F.sum(F.when(F.abs("gap_minutes") <= 2, F.col("count")).otherwise(0)) / F.sum("count"), 2)
        .alias("within_2_min_pct"),
    ).orderBy("source", "order_version"))
    report.line("  most common gaps:")
    ranked = gaps.withColumn("rank", F.row_number().over(
        Window.partitionBy("source", "order_version").orderBy(F.desc("count"))))
    table(report, ranked.filter("rank <= 8").drop("rank").orderBy("source", "order_version", F.desc("count")))
    gaps.unpersist()


def lead_14_values(report, s):
    """Discounts, quantities and zero prices that look too big or too small."""
    lines = s.lines.withColumn("line_value", F.col("quantity") * F.col("unit_price_ghs"))
    table(report, lines.groupBy("version").agg(
        F.count(F.lit(1)).alias("lines"),
        F.sum((F.col("discount_ghs") > F.col("line_value")).cast("long")).alias("discount_over_value"),
        F.sum(((F.col("discount_ghs") == F.col("line_value")) & (F.col("line_value") > 0)).cast("long"))
        .alias("discount_equals_value"),
        F.sum((F.col("unit_price_ghs") == 0).cast("long")).alias("price_0"),
        F.sum((F.col("quantity") >= 50).cast("long")).alias("quantity_50_plus"),
    ).orderBy("version"))
    over = lines.filter(F.col("discount_ghs") > F.col("line_value"))
    report.line("  largest discounts bigger than the line's value:")
    table(report, over.select("order_id", "line_no", "version", "channel", "quantity", "unit_price_ghs",
                              "line_value", "discount_ghs", "promo_code")
          .orderBy(F.desc("discount_ghs")), limit=10)
    report.line("  discount / line value, where the discount is bigger (most common, rounded):")
    table(report, over.filter(F.col("line_value") > 0)
          .groupBy(F.round(F.col("discount_ghs") / F.col("line_value"), 0).cast("double").alias("times_value"))
          .count().orderBy(F.desc("count")), limit=10)
    number(report, "of those over-value lines, how many Finance corrected",
           over.select("order_id", "line_no").distinct()
           .join(s.corrections, ["order_id", "line_no"], "left_semi").count())
    quantity = (F.when(F.col("quantity") == 1, "1").when(F.col("quantity") <= 5, "2-5")
                .when(F.col("quantity") <= 10, "6-10").when(F.col("quantity") <= 50, "11-50").otherwise("51+"))
    report.line("  quantity per line:")
    table(report, lines.groupBy("version", quantity.alias("quantity")).agg(
        F.count(F.lit(1)).alias("lines"), F.min("quantity").alias("from")).orderBy("version", "from").drop("from"))
    report.line("  lines with price 0, by promo code and channel:")
    table(report, lines.filter(F.col("unit_price_ghs") == 0).groupBy("promo_code", "channel").count()
          .orderBy(F.desc("count")), limit=10)
    report.line("  events with price 0, by event_type:")
    table(report, s.old.filter(F.col("price_ghs") == 0).groupBy("event_type").count()
          .withColumn("source", F.lit("CLICKSTREAM_OLD"))
          .unionByName(s.new.filter(F.col("price_pesewas") == 0).groupBy("event_type").count()
                       .withColumn("source", F.lit("CLICKSTREAM_NEW")))
          .select("source", "event_type", "count").orderBy("source", "event_type"))


def lead_15_products(report, s):
    """Products: duplicated ids or names, ids not in the catalogue, sales before launch."""
    p = s.products
    catalogue = p.select("product_id").distinct()
    number(report, "product rows", p.count())
    number(report, "distinct product_ids (exact)", catalogue.count())
    number(report, "product_ids with more than one row", p.groupBy("product_id").count().filter("count > 1").count())
    names = p.groupBy("product_name").agg(F.countDistinct("product_id").alias("product_ids")).filter("product_ids > 1")
    number(report, "product names used by more than one product_id", names.count())
    table(report, names.orderBy(F.desc("product_ids"), "product_name"), limit=10)
    for label, frame in (("CLICKSTREAM_OLD", s.old), ("CLICKSTREAM_NEW", s.new), ("ORDERS", s.lines)):
        number(report, f"{label} rows with a product_id not in the catalogue",
               frame.filter(F.col("product_id").isNotNull())
               .join(F.broadcast(catalogue), "product_id", "left_anti").count())
    number(report, "promotions whose hero_product_id is not in the catalogue",
           s.promotions.join(F.broadcast(catalogue), s.promotions.hero_product_id == catalogue.product_id,
                             "left_anti").count())
    early = (s.lines.join(F.broadcast(p.select("product_id", "launched_on")), "product_id")
             .filter(F.to_date("order_ts") < F.col("launched_on")))
    report.line("  order lines dated before their product's launch:")
    table(report, early.groupBy("version").count().orderBy("version"))
    table(report, early.select("order_id", "line_no", "product_id", "order_ts", "launched_on")
          .orderBy("order_ts"), limit=10)


def lead_16_rules(report, s):
    """Missing values that follow a rule: rows breaking each rule (0 means the nulls are expected)."""
    for name, frame, price in (("CLICKSTREAM_OLD", s.old, "price_ghs"), ("CLICKSTREAM_NEW", s.new, "price_pesewas")):
        is_search = F.col("event_type") == "search"
        is_purchase = F.col("event_type") == "purchase"
        rules = [
            ("search event with a product_id", is_search & F.col("product_id").isNotNull()),
            ("non-search event without a product_id", ~is_search & F.col("product_id").isNull()),
            (f"product_id and {price}: one missing, the other not",
             F.col("product_id").isNull() != F.col(price).isNull()),
            ("purchase event without an order_id", is_purchase & F.col("order_id").isNull()),
            ("non-purchase event with an order_id", ~is_purchase & F.col("order_id").isNotNull()),
        ]
        if name == "CLICKSTREAM_NEW":
            app = F.col("device").isin("android", "ios")
            rules += [
                ("android/ios event without an app_version", app & F.col("app_version").isNull()),
                ("mobile_web/desktop event with an app_version", ~app & F.col("app_version").isNotNull()),
            ]
        counts = frame.agg(*[F.sum(rule.cast("long")).alias(f"rule{i}") for i, (_, rule) in enumerate(rules)]).first()
        report.line(f"\n  {name}:")
        for i, (label, _) in enumerate(rules):
            number(report, label, counts[f"rule{i}"] or 0)


def lead_17_promotions(report, s):
    """The promotions calendar against the order lines."""
    promos = s.promotions
    number(report, "promotion rows", promos.count())
    number(report, "distinct promo_codes (exact)", promos.select("promo_code").distinct().count())
    repeated = promos.groupBy("promo_code").count().filter("count > 1").select("promo_code")
    report.line("  promo_codes listed more than once:")
    table(report, promos.join(repeated, "promo_code", "left_semi").orderBy("promo_code", "starts_at_local"))
    number(report, "promotions that end at or before they start",
           promos.filter(F.col("ends_at_local") <= F.col("starts_at_local")).count())
    used = s.lines.filter(F.col("promo_code").isNotNull()).groupBy("promo_code").agg(
        F.count(F.lit(1)).alias("lines"), F.min("order_ts").alias("first_order"), F.max("order_ts").alias("last_order"))
    report.line("  promo codes on order lines but not in the calendar:")
    table(report, used.join(promos.select("promo_code").distinct(), "promo_code", "left_anti")
          .orderBy(F.desc("lines")))
    report.line("  calendar promotions no order line used:")
    table(report, promos.join(used.select("promo_code"), "promo_code", "left_anti")
          .select("promo_code", "promo_name", "starts_at_local").orderBy("starts_at_local"))
    report.line("  calendar categories that are not product categories:")
    table(report, promos.select("category").distinct()
          .join(s.products.select("category").distinct(), "category", "left_anti"))
    a, b = promos.alias("a"), promos.alias("b")
    overlaps = a.join(b, (F.col("a.category") == F.col("b.category")) & (F.col("a.promo_code") < F.col("b.promo_code"))
                      & (F.col("a.starts_at_local") < F.col("b.ends_at_local"))
                      & (F.col("b.starts_at_local") < F.col("a.ends_at_local")))
    report.line("  promotions in the same category whose windows overlap:")
    table(report, overlaps.select(F.col("a.category").alias("category"), F.col("a.promo_code").alias("promo_a"),
                                  F.col("b.promo_code").alias("promo_b"),
                                  F.col("a.starts_at_local").alias("a_starts"),
                                  F.col("b.starts_at_local").alias("b_starts")).orderBy("a_starts"), limit=20)
    placed = promo_placement(s)
    report.line("  order lines with a calendar promo code, against that promotion's window:")
    table(report, placed.groupBy("version", "where").count().orderBy("version", "where"))
    offset = F.round((F.unix_timestamp(F.col("order_ts").cast("timestamp"))
                      - F.unix_timestamp(F.col("starts_at_local").cast("timestamp"))) / 3600, 1)
    report.line("  hours from promotion start, for lines outside the window (most common):")
    table(report, placed.filter(F.col("where") != "inside window")
          .groupBy("version", offset.cast("double").alias("hours_from_start")).count()
          .orderBy(F.desc("count")), limit=15)


# ---------------------------------------------------------------- follow-up leads

def lead_18_one_hour_orders(report, s):
    """Which orders are stamped one hour after their purchase event? (follow-up to leads 13 and 17)"""
    events = (
        purchase_gap_groups(s)
        .withColumn("order_month", F.date_format("order_ts", "yyyy-MM"))
        .withColumn("order_hour", F.hour(F.col("order_ts").cast("timestamp")))
        .cache()
    )

    def shares(*groups):
        return (events.groupBy(*groups).agg(
                    F.count(F.lit(1)).alias("purchases"),
                    F.sum((F.col("gap_group") == "one hour").cast("long")).alias("one_hour"),
                    F.sum((F.col("gap_group") == "other").cast("long")).alias("other"))
                .withColumn("one_hour_pct", F.round(100 * F.col("one_hour") / F.col("purchases"), 2))
                .orderBy(*groups))

    report.line("  purchase events grouped by gap to their order: on time (0 to -2 min),")
    report.line("  one hour (-58 to -62 min), other (anything else)")
    for title, groups in (("by source and order version", ["source", "order_version"]),
                          ("by channel", ["channel"]), ("by device", ["device"]), ("by city", ["city"]),
                          ("by hour of order_ts", ["order_hour"]), ("by month of order_ts", ["order_month"])):
        report.line(f"\n  {title}:")
        table(report, shares(*groups))
    per_order = events.groupBy("order_id").agg(
        F.max((F.col("gap_group") == "one hour").cast("int")).alias("one_hour"),
        F.max((F.col("gap_group") == "on time").cast("int")).alias("on_time"))
    number(report, "orders with purchase events in both groups",
           per_order.filter("one_hour = 1 and on_time = 1").count())
    placed = promo_placement(s).join(per_order.select("order_id", "one_hour"), "order_id", "left")
    report.line("\n  promo order lines against their promotion's window, by group (1 = one hour):")
    table(report, placed.groupBy("version", "where", "one_hour").count().orderBy("version", "where", "one_hour"))
    moved = F.col("order_ts") - F.expr("INTERVAL 1 HOUR")
    report.line("  one-hour lines outside the window, with order_ts moved back one hour:")
    table(report, placed.filter((F.col("one_hour") == 1) & (F.col("where") != "inside window"))
          .withColumn("after_moving", F.when((moved >= F.col("starts_at_local")) & (moved < F.col("ends_at_local")),
                                             "inside window").otherwise("still outside"))
          .groupBy("version", "after_moving").count().orderBy("version", "after_moving"))
    events.unpersist()


def lead_19_handover_gap(report, s):
    """The near-empty clickstream days at the handover: did shopping stop, or are events missing? (follow-up to 10)"""
    events = (s.old.select(F.to_date("event_ts").alias("day"), F.lit("old").alias("system"), "event_type")
              .unionByName(s.new.select(F.to_date("event_ts").alias("day"), F.lit("new").alias("system"),
                                        "event_type")))
    per_day_events = events.filter(F.col("day").between(*HANDOVER_GAP_DAYS)).groupBy("day").agg(
        F.sum((F.col("system") == "old").cast("long")).alias("old_events"),
        F.sum((F.col("system") == "new").cast("long")).alias("new_events"),
        F.sum((F.col("event_type") == "purchase").cast("long")).alias("purchase_events"))
    per_day_orders = (s.lines.withColumn("day", F.to_date("order_ts"))
                      .filter(F.col("day").between(*HANDOVER_GAP_DAYS)).groupBy("day").agg(
                          F.count(F.lit(1)).alias("order_lines"),
                          F.countDistinct("order_id").alias("orders")))
    report.line("  per day: events by system, purchase events, order lines and orders:")
    table(report, per_day_events.join(per_day_orders, "day", "full").orderBy("day"))
    old_last = s.old.agg(F.date_format(F.max("event_ts"), TIME_FORMAT)).first()[0]
    new_first = s.new.agg(F.date_format(F.min("event_ts"), TIME_FORMAT)).first()[0]
    report.line(f"  last old-system event:  {old_last}")
    report.line(f"  first new-system event: {new_first} (UTC)")
    between = s.lines.filter((F.col("order_ts") > F.lit(old_last).cast("timestamp_ntz"))
                             & (F.col("order_ts") < F.lit(new_first).cast("timestamp_ntz")))
    number(report, "order lines placed between those two moments", between.count())
    number(report, "orders placed between those two moments", between.select("order_id").distinct().count())


def lead_20_prelaunch_lines(report, s):
    """Order lines dated before their product's launch: are they free gifts? (follow-up to 15)"""
    lines = (s.lines.join(F.broadcast(s.products.select("product_id", "launched_on")), "product_id")
             .withColumn("before_launch", F.to_date("order_ts") < F.col("launched_on"))
             .withColumn("promo_group", F.when(F.col("promo_code") == "FREEGIFT", "FREEGIFT")
                         .when(F.col("promo_code").isNotNull(), "other promo code")
                         .otherwise("no promo code"))
             .withColumn("price_0", F.col("unit_price_ghs") == 0))
    table(report, lines.groupBy("before_launch", "promo_group", "price_0").count()
          .orderBy("before_launch", "promo_group", "price_0"))


def lead_21_resent_statuses(report, s):
    """The re-sent export: which statuses changed, and which copy is newer? (follow-up to 1)"""
    first, second = RESENT_EXPORTS
    key = ["order_id", "line_no"]
    a = s.v2.filter(F.col("export_date") == first).select(
        *key, F.col("status").alias("status_first"), F.col("exported_at").alias("exported_first"))
    b = s.v2.filter(F.col("export_date") == second).select(
        *key, F.col("status").alias("status_second"), F.col("exported_at").alias("exported_second"))
    both = a.join(b, key, "full").cache()
    report.line(f"  first copy: export {first}; second copy: export {second}")
    number(report, "lines only in the first copy", both.filter(F.col("status_second").isNull()).count())
    number(report, "lines only in the second copy", both.filter(F.col("status_first").isNull()).count())
    report.line("  exported_at of each copy:")
    table(report, both.groupBy("exported_first", "exported_second").count())
    report.line("  status in the first copy against status in the second copy:")
    table(report, both.groupBy("status_first", "status_second").count().orderBy(F.desc("count")))
    both.unpersist()


def lead_22_promo_lines_without_discount(report, s):
    """Promo lines with no discount: is the product outside the promotion? (follow-up to 9)"""
    key = ["order_id", "line_no"]
    line_value = F.col("quantity") * F.col("unit_price_ghs")
    scope = (F.when(F.col("product_id") == F.col("hero_product_id"), "hero product")
             .when((F.col("promo_category") == "ALL") | (F.col("promo_category") == F.col("product_category")),
                   "promotion's category")
             .otherwise("other category"))
    amount = (F.when(F.col("discount_ghs") == 0, "no discount")
              .when(line_value == 0, "zero line value")
              .when(F.round(F.col("discount_ghs") / line_value, 2)
                    == F.col("discount_pct").cast("decimal(5,2)") / 100, "discount = promotion %")
              .otherwise("other amount"))
    corrected = s.corrections.select(*key).distinct().withColumn("corrected", F.lit(True))
    lines = (promo_placement(s)
             .join(F.broadcast(s.products.select("product_id", F.col("category").alias("product_category"))),
                   "product_id")
             .join(corrected, key, "left")
             .withColumn("corrected", F.coalesce("corrected", F.lit(False)))
             .withColumn("scope", scope)
             .withColumn("amount", amount))
    report.line("  calendar promo lines (FREEGIFT not included), by product scope, discount and correction:")
    table(report, lines.groupBy("version", "scope", "amount", "corrected").count()
          .orderBy("version", "scope", "amount", "corrected"))
    report.line("  lines with some other amount: discount / line value against the promotion %:")
    table(report, lines.filter(F.col("amount") == "other amount")
          .groupBy("discount_pct", F.round(F.col("discount_ghs") / line_value, 2).cast("double").alias("ratio"))
          .count().orderBy(F.desc("count")), limit=10)


def lead_23_large_quantities(report, s):
    """Order lines with large quantities: bulk buying or errors? (follow-up to 14)"""
    lines = (s.lines.join(F.broadcast(s.products.select("product_id", "category", "subcategory")), "product_id")
             .withColumn("large", F.col("quantity") > 50))
    report.line("  by category:")
    table(report, lines.groupBy("category").agg(
        F.count(F.lit(1)).alias("lines"),
        F.sum(F.col("large").cast("long")).alias("quantity_51_plus"),
    ).withColumn("pct", F.round(100 * F.col("quantity_51_plus") / F.col("lines"), 2)).orderBy("category"))
    large = lines.filter("large")
    report.line("  lines with quantity 51+, by subcategory (most first):")
    table(report, large.groupBy("category", "subcategory").count().orderBy(F.desc("count")), limit=10)
    report.line("  lines with quantity 51+, by channel and status:")
    table(report, large.groupBy("channel", "status").count().orderBy("channel", "status"))
    report.line("  most common quantities among them:")
    table(report, large.groupBy("quantity").count().orderBy(F.desc("count")), limit=10)
    per_customer = large.groupBy("customer_num").count()
    stats = per_customer.agg(F.count(F.lit(1)).alias("customers"), F.sum("count").alias("lines")).first()
    top10 = per_customer.orderBy(F.desc("count")).limit(10).agg(F.sum("count")).first()[0]
    number(report, "lines with quantity 51+", stats["lines"] or 0)
    number(report, "customers with at least one such line", stats["customers"])
    number(report, "of those lines, how many belong to the top 10 customers", top10 or 0)


# ---------------------------------------------------------------- checks before cleaning rules

def lead_24_rule_checks(report, s):
    """Before the cleaning rules: app shift dates and coverage, direction, the bulk customer, correction amounts."""
    key = ["order_id", "line_no"]
    # The re-sent export holds a second copy of 220,811 lines (lead 1); count each line once here.
    lines = s.lines.dropDuplicates(key)

    # A. When the app shift starts and ends, and whether it covers every app order in between.
    events = purchase_gap_groups(s).cache()
    shifted = F.col("gap_group") == "one hour"
    on_time = F.col("gap_group") == "on time"
    is_app = F.col("channel") == "app"
    report.line("  A. When the one-hour shift starts and ends (order_ts as stamped):")
    bounds = events.filter(shifted).agg(
        F.date_format(F.min("order_ts"), TIME_FORMAT).alias("first"),
        F.date_format(F.max("order_ts"), TIME_FORMAT).alias("last")).first()
    first = F.lit(bounds["first"]).cast("timestamp_ntz")
    last = F.lit(bounds["last"]).cast("timestamp_ntz")
    report.line(f"  first one-hour order: {bounds['first']}")
    report.line(f"  last one-hour order:  {bounds['last']}")
    around = events.filter(is_app & on_time).agg(
        F.date_format(F.max(F.when(F.col("order_ts") < first, F.col("order_ts"))), TIME_FORMAT).alias("before"),
        F.date_format(F.min(F.when(F.col("order_ts") > last, F.col("order_ts"))), TIME_FORMAT).alias("after")).first()
    report.line(f"  last on-time app order before it:  {around['before']}")
    report.line(f"  first on-time app order after it:  {around['after']}")
    in_period = F.col("order_ts").between(first, last)
    number(report, "app purchase events in the period", events.filter(is_app & in_period).count())
    number(report, "of them one hour", events.filter(is_app & in_period & shifted).count())
    number(report, "of them on time", events.filter(is_app & in_period & on_time).count())
    number(report, "one-hour purchase events not on the app", events.filter(shifted & ~is_app).count())

    # B. Direction: move every shifted order back one hour and look where it lands.
    shifted_orders = events.filter(shifted).select("order_id").distinct()
    moved = F.col("order_ts") - F.expr("INTERVAL 1 HOUR")
    report.line("\n  B. Shifted promo lines with order_ts moved back one hour:")
    table(report, promo_placement(s).join(shifted_orders, "order_id", "left_semi")
          .withColumn("after_moving",
                      F.when((moved >= F.col("starts_at_local")) & (moved < F.col("ends_at_local")), "inside window")
                      .when(moved < F.col("starts_at_local"), "before start")
                      .otherwise("after end"))
          .groupBy("version", "where", "after_moving").count().orderBy("version", "where", "after_moving"))
    report.line("  every shifted order line, moved back one hour: does its day or month change?")
    table(report, lines.join(shifted_orders, "order_id", "left_semi").groupBy("version").agg(
        F.count(F.lit(1)).alias("lines"),
        F.sum((F.to_date(moved) != F.to_date("order_ts")).cast("long")).alias("day_changes"),
        F.sum((F.date_format(moved, "yyyy-MM") != F.date_format("order_ts", "yyyy-MM")).cast("long"))
        .alias("month_changes"),
    ).orderBy("version"))
    events.unpersist()

    # C. The customer who holds every line with quantity 51+ (lead 23).
    report.line("\n  C. The customer with the quantity 51+ lines:")
    customer = (s.lines.filter("quantity > 50").groupBy("customer_num").count()
                .orderBy(F.desc("count")).first()["customer_num"])
    report.line(f"  customer_num: {customer}")
    valued = (lines.withColumn("value_ghs", F.col("quantity") * F.col("unit_price_ghs"))
              .withColumn("net_ghs", F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs"))
              .withColumn("bulk_customer", F.col("customer_num") == customer))
    totals = valued.groupBy("bulk_customer").agg(
        F.count(F.lit(1)).alias("lines"),
        F.countDistinct("order_id").alias("orders"),
        F.sum((F.col("quantity") > 50).cast("long")).alias("lines_51_plus"),
        F.sum((F.col("quantity") <= 50).cast("long")).alias("lines_50_or_less"),
        F.sum("value_ghs").alias("gross_ghs"),
        F.sum("net_ghs").alias("net_ghs"),
        F.min("order_ts").alias("first_order"),
        F.max("order_ts").alias("last_order"),
    ).orderBy("bulk_customer")
    report.line("  all statuses, each line counted once:")
    table(report, totals)
    rows = {row["bulk_customer"]: row for row in totals.collect()}
    if True in rows and False in rows:
        whole_net = rows[True]["net_ghs"] + rows[False]["net_ghs"]
        whole_lines = rows[True]["lines"] + rows[False]["lines"]
        report.line(f"  bulk customer share of net value: {100 * float(rows[True]['net_ghs']) / float(whole_net):.2f} %")
        report.line(f"  bulk customer share of lines:     {100 * rows[True]['lines'] / whole_lines:.2f} %")
    bulk = valued.filter("bulk_customer")
    report.line("  its lines by version, channel and promo code use:")
    table(report, bulk.groupBy("version", "channel", F.col("promo_code").isNotNull().alias("has_promo"))
          .count().orderBy("version", "channel", "has_promo"))
    report.line("  its lines and orders per month:")
    table(report, bulk.groupBy(F.date_format("order_ts", "yyyy-MM").alias("month")).agg(
        F.count(F.lit(1)).alias("lines"), F.countDistinct("order_id").alias("orders")).orderBy("month"))
    report.line("  its clickstream events by type:")
    table(report, s.old.filter(F.col("customer_id") == customer).groupBy("event_type").count()
          .withColumn("source", F.lit("CLICKSTREAM_OLD"))
          .unionByName(s.new.filter(F.col("customer_id") == customer).groupBy("event_type").count()
                       .withColumn("source", F.lit("CLICKSTREAM_NEW")))
          .select("source", "event_type", "count").orderBy("source", "event_type"))

    # D. Finance's correct_discount_ghs against quantity x unit price x the promotion's percentage.
    report.line("\n  D. Finance's correct_discount_ghs against the promotion's percentage:")
    expected = F.round(F.col("quantity") * F.col("unit_price_ghs") * F.col("discount_pct") / 100, 2)
    difference = F.col("correct_discount_ghs") - expected
    checked = (s.corrections.dropDuplicates(key)
               .join(lines.select(*key, "quantity", "unit_price_ghs", "discount_ghs", "promo_code"), key)
               .join(s.promotions.select("promo_code", "discount_pct"), "promo_code", "left")
               .withColumn("expected_ghs", expected)
               .withColumn("result", F.when(F.col("discount_pct").isNull(), "no calendar promotion")
                           .when(difference == 0, "equals promotion %")
                           .when(F.abs(difference) <= F.lit(0.01).cast("decimal(4,2)"), "within 0.01")
                           .otherwise("differs"))
               .cache())
    number(report, "corrections (once each) that match an order line", checked.count())
    table(report, checked.groupBy("result").count().orderBy(F.desc("count")))
    report.line("  largest differences:")
    table(report, checked.filter(F.col("result") == "differs")
          .select(*key, "quantity", "unit_price_ghs", "discount_pct", "expected_ghs", "correct_discount_ghs")
          .orderBy(F.desc(F.abs(F.col("correct_discount_ghs") - F.col("expected_ghs")))), limit=10)
    added = checked.agg(F.sum(F.col("correct_discount_ghs") - F.col("discount_ghs"))).first()[0]
    report.line(f"  discount the corrections add (sum of correct minus recorded): {added} GHS")
    checked.unpersist()


LEADS = {
    1: lead_01_order_lines_in_several_exports,
    2: lead_02_repeated_event_ids,
    3: lead_03_prices,
    5: lead_05_guests,
    6: lead_06_customers,
    7: lead_07_corrections_matching,
    8: lead_08_repeated_corrections,
    9: lead_09_discounts_by_channel,
    10: lead_10_handover,
    11: lead_11_late_events,
    12: lead_12_outside_window,
    13: lead_13_time_zones,
    14: lead_14_values,
    15: lead_15_products,
    16: lead_16_rules,
    17: lead_17_promotions,
    18: lead_18_one_hour_orders,
    19: lead_19_handover_gap,
    20: lead_20_prelaunch_lines,
    21: lead_21_resent_statuses,
    22: lead_22_promo_lines_without_discount,
    23: lead_23_large_quantities,
    24: lead_24_rule_checks,
}


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True)
    parser.add_argument("--leads", default="all", help="comma-separated lead numbers, or all (default)")
    args = parser.parse_args()

    if args.leads == "all":
        chosen = sorted(LEADS)
        job = "test_leads"
    else:
        try:
            chosen = [int(part) for part in args.leads.split(",")]
        except ValueError:
            parser.error("--leads takes numbers separated by commas, such as 1,7")
        unknown = [n for n in chosen if n not in LEADS]
        if unknown:
            parser.error(f"unknown lead(s) {unknown}; choose from {sorted(LEADS)} (lead 4 is in profile_values)")
        job = "test_leads_only_" + "_".join(str(n) for n in chosen)

    root = config.dataset_root(args.dataset)
    spark = get_spark("test_leads")
    sources = Sources(spark, root)

    with Report(job, args.dataset, spark.version) as report:
        report.line(f"Lead tests on {root}")
        for n in chosen:
            test = LEADS[n]
            report.line(f"\n== Lead {n}: {test.__doc__.splitlines()[0]}")
            started = time.monotonic()
            test(report, sources)
            report.line(f"  (lead {n} took {time.monotonic() - started:.0f} s)")

    spark.stop()


if __name__ == "__main__":
    main()
