"""Gaps found when the findings were cross-checked against the generator, each proved from the data.

Lead 25. The generator was read only as a cross-check; nothing here is a
finding until the data shows it. Parts: pending statuses, file sizes,
duplicate events by day and file, the busiest products, buying sessions, and
the events just outside the window (follow-up to leads 2, 11, 12, 23 and 24).
"""
from pyspark.sql import functions as F

from kloudkart.rules import WINDOW_END, WINDOW_START  # DR-23: the same window the pipeline keeps
from kloudkart.findings import BULK_CUSTOMER, RESENT_EXPORTS
from kloudkart.reports import number, table


def lead_25_cross_check_gaps(report, s):
    """Cross-check gaps, proved from the data: pending statuses, files, duplicate days, busy products, buying sessions, window edges."""
    key = ["order_id", "line_no"]

    # a. Is "pending" a real status, or orders that had not settled when exported?
    report.line("  a. Pending status by days from the order to its export (the re-sent copy left out):")
    lines = s.lines.withColumn("days_before_export", F.datediff("export_date", F.to_date("order_ts")))
    regular = lines.filter(F.col("export_date") != F.lit(RESENT_EXPORTS[1]).cast("date"))
    bucket = (F.when(F.col("days_before_export") <= 10, F.col("days_before_export").cast("string"))
              .otherwise("11+"))
    table(report, regular.groupBy(bucket.alias("days_before_export")).agg(
        F.count(F.lit(1)).alias("lines"),
        F.sum((F.col("status") == "pending").cast("long")).alias("pending"),
        F.min("days_before_export").alias("from"),
    ).withColumn("pending_pct", F.round(100 * F.col("pending") / F.col("lines"), 2))
          .orderBy("from").drop("from"))
    report.line("  status mix of lines exported 11+ days after the order:")
    settled = regular.filter(F.col("days_before_export") > 10)
    total_settled = settled.count()
    table(report, settled.groupBy("status").count()
          .withColumn("pct", F.round(100 * F.col("count") / F.lit(total_settled), 2)).orderBy(F.desc("count")))
    number(report, f"pending lines in the refreshed copy (export {RESENT_EXPORTS[1]})",
           lines.filter((F.col("export_date") == F.lit(RESENT_EXPORTS[1]).cast("date"))
                        & (F.col("status") == "pending")).count())
    pend = regular.filter(F.col("status") == "pending").agg(
        F.count(F.lit(1)).alias("lines"),
        F.sum(F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")).alias("net_ghs")).first()
    number(report, "pending lines in the regular exports", pend["lines"])
    report.line(f"  their net value: {pend['net_ghs']} GHS")

    # b. Files and rows per file in each clickstream layout, by file-name type.
    report.line("\n  b. Clickstream files by name type:")
    kind = (F.when(F.col("file").startswith("mb-"), "mb-")
            .when(F.col("file").contains("resend"), "resend").otherwise("part-"))
    for name, frame, folder in (
            ("CLICKSTREAM_OLD", s.old, F.format_string("year=%d/month=%02d", "year", "month")),
            ("CLICKSTREAM_NEW", s.new, F.col("ingest_date").cast("string"))):
        files = frame.groupBy(F.col("_metadata.file_name").alias("file"), folder.alias("folder")).count()
        report.line(f"  {name}:")
        table(report, files.groupBy(kind.alias("kind")).agg(
            F.countDistinct("folder").alias("folders"),
            F.count(F.lit(1)).alias("files"),
            F.sum("count").alias("rows"),
            F.min("count").alias("min_rows"),
            F.round(F.avg("count"), 0).cast("long").alias("avg_rows"),
            F.max("count").alias("max_rows"),
            F.min("folder").alias("first_folder"),
            F.max("folder").alias("last_folder"),
        ).orderBy("kind"))

    # c. The repeated event_ids of lead 2: which event days, which folders and files.
    report.line("\n  c. Rows sharing an event_id in CLICKSTREAM_NEW, by day of event_ts:")
    repeated = s.new.groupBy("event_id").count().filter("count > 1").select("event_id")
    shared = (s.new.select("event_id", "event_ts", "ingest_date", F.col("_metadata.file_name").alias("file"))
              .join(repeated, "event_id", "left_semi")
              .withColumn("event_day", F.to_date("event_ts"))
              .cache())
    table(report, shared.groupBy("event_day").count().orderBy("event_day"), limit=40)
    report.line("  the same rows by folder and file-name type:")
    table(report, shared.groupBy("ingest_date", kind.alias("kind")).agg(
        F.count(F.lit(1)).alias("rows"), F.countDistinct("file").alias("files")).orderBy("ingest_date", "kind"),
          limit=40)
    shared.unpersist()

    # d. Is the work spread evenly over products, or do a few take most of it?
    report.line("\n  d. Busiest products:")
    names = s.products.select("product_id", "product_name", "category")
    events = (s.old.select("product_id").unionByName(s.new.select("product_id"))
              .filter(F.col("product_id").isNotNull()))
    total_events = events.count()
    report.line(f"  events with a product (both systems): {total_events:,}")
    table(report, events.groupBy("product_id").count().orderBy(F.desc("count")).limit(5)
          .join(names, "product_id")
          .withColumn("pct", F.round(100 * F.col("count") / F.lit(total_events), 2))
          .orderBy(F.desc("count")))
    once = s.lines.dropDuplicates(key)
    total_lines = once.count()
    report.line(f"  order lines (each once): {total_lines:,}")
    table(report, once.groupBy("product_id").count().orderBy(F.desc("count")).limit(5)
          .join(names, "product_id")
          .withColumn("pct", F.round(100 * F.col("count") / F.lit(total_lines), 2))
          .orderBy(F.desc("count")))

    # e. Views, searches and purchases inside sessions that bought something.
    report.line(f"\n  e. Sessions with at least one purchase: everyone else against customer {BULK_CUSTOMER}:")
    for name, frame, view in (("CLICKSTREAM_OLD", s.old, "page_view"), ("CLICKSTREAM_NEW", s.new, "view")):
        sessions = frame.groupBy("session_id").agg(
            F.sum((F.col("event_type") == view).cast("long")).alias("views"),
            F.sum((F.col("event_type") == "search").cast("long")).alias("searches"),
            F.sum((F.col("event_type") == "purchase").cast("long")).alias("purchases"),
            F.max(F.coalesce(F.col("customer_id") == BULK_CUSTOMER, F.lit(False)).cast("int")).alias("bulk"))
        report.line(f"  {name}:")
        table(report, sessions.filter("purchases > 0").groupBy("bulk").agg(
            F.count(F.lit(1)).alias("sessions"),
            F.sum("views").alias("views"),
            F.sum("searches").alias("searches"),
            F.sum("purchases").alias("purchases"),
        ).withColumn("views_per_purchase", F.round(F.col("views") / F.col("purchases"), 2))
              .withColumn("searches_per_purchase", F.round(F.col("searches") / F.col("purchases"), 3))
              .orderBy("bulk"))

    # f. The events just outside the window (lead 12): do their sessions carry on inside it?
    report.line("\n  f. Sessions with events outside the two-year window:")
    start_ntz = F.lit(WINDOW_START).cast("timestamp_ntz")
    end_utc = F.lit(WINDOW_END).cast("timestamp")
    for name, frame, outside, inside_label in (
            ("CLICKSTREAM_OLD (before the start)", s.old, F.col("event_ts") < start_ntz, "continues_inside"),
            ("CLICKSTREAM_NEW (after the end)", s.new, F.col("event_ts") >= end_utc, "started_inside")):
        edge = frame.filter(outside).select("session_id").distinct()
        per_session = frame.join(edge, "session_id", "left_semi").groupBy("session_id").agg(
            F.max((~outside).cast("int")).alias(inside_label),
            F.max((F.col("event_type") == "purchase").cast("int")).alias("has_purchase"))
        report.line(f"  {name}:")
        table(report, per_session.groupBy(inside_label, "has_purchase").count()
              .orderBy(inside_label, "has_purchase"))
