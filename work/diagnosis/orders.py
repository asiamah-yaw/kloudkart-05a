"""Investigations of the order lines: repeated exports, customers, values, the re-sent statuses, large quantities.

Leads 1, 6, 14, 21 and 23.
"""
from pyspark.sql import functions as F

from diagnosis.sources import differing_columns
from kloudkart.findings import RESENT_EXPORTS
from kloudkart.reports import number, table

# The values of an order line that should be identical in every copy of it.
# customer_num (the number in both versions) is used, not customer_id, whose
# format differs between versions.
LINE_VALUES = ["customer_num", "product_id", "quantity", "unit_price_ghs", "discount_ghs",
               "promo_code", "order_ts", "channel", "city", "status"]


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
