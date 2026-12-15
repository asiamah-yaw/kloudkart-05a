"""Investigations of Finance's correction list: does each correction find its line, and is any repeated?

Leads 7 and 8.
"""
from pyspark.sql import functions as F

from kloudkart.reports import number, table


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
