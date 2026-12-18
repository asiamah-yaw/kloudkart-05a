"""Investigations of the clickstream: duplicates, guests, the handover, late and edge events, null rules.

Leads 2, 5, 10, 11, 12, 16 and 19.
"""
from pyspark.sql import functions as F

from diagnosis.sources import TIME_FORMAT, differing_columns
from kloudkart.rules import WINDOW_END, WINDOW_START  # DR-23: the same window the pipeline keeps
from kloudkart.reports import number, table

# Days either side of where profile_values showed the old system handing over (E-030).
EVENT_HANDOVER_DAYS = ("2025-07-08", "2025-07-17")
ORDER_HANDOVER_DAYS = ("2025-06-28", "2025-07-04")

# The days around the near-empty clickstream days lead 10 found (2025-07-12, 2025-07-13).
HANDOVER_GAP_DAYS = ("2025-07-10", "2025-07-15")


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
