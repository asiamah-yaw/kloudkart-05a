"""Finance's correction list, applied to the curated order lines as its own commit (DR-26, DR-31).

prepare() is a pure transform: it decides which corrections apply and which
leave, with their reasons. apply() is the one write: a MERGE that sets each
corrected line's discount to Finance's amount, as a separate Iceberg commit,
so the snapshot before it still shows the discounts as recorded.
"""
from pathlib import PurePath

from pyspark.sql import Window
from pyspark.sql import functions as F

from kloudkart import config, rejects

SOURCE = "corrections"
SOURCE_FILE = PurePath(config.CORRECTIONS_FILE).name
KEY = ["order_id", "line_no"]

# What a rejected correction keeps: every column of the file.
READ_COLUMNS = ["order_id", "line_no", "correct_discount_ghs", "reason", "raised_on"]


def _key():
    """A rejected correction's key: order_id:line_no."""
    return F.concat_ws(":", F.col("order_id"), F.col("line_no").cast("string"))


def prepare(corrections, order_lines, run_id):
    """(corrections to apply, one per line; rejected rows) from the raw list and the curated order lines."""
    rows = corrections.withColumn("source_file", F.lit(SOURCE_FILE))
    # DR-26: a line corrected more than once keeps one correction; the order makes the choice repeatable.
    first = Window.partitionBy(*KEY).orderBy("correct_discount_ghs", "reason", "raised_on")
    ranked = rows.withColumn("_copy", F.row_number().over(first))
    repeats = ranked.filter(F.col("_copy") > 1)
    unique = ranked.filter(F.col("_copy") == 1).drop("_copy")
    lines = order_lines.select(*KEY)
    applicable = unique.join(lines, KEY, "left_semi").select(*KEY, "correct_discount_ghs", "reason")
    not_found = unique.join(lines, KEY, "left_anti")
    rejected = (
        rejects.rows(repeats, SOURCE, "duplicate_correction", _key(), run_id, READ_COLUMNS)
        .unionByName(rejects.rows(not_found, SOURCE, "correction_order_not_found", _key(), run_id, READ_COLUMNS))
    )
    return applicable, rejected


def apply(spark, applicable, table):
    """MERGE Finance's amounts into the order lines: one commit, nothing else changes (DR-31)."""
    view = "_kloudkart_corrections"
    applicable.createOrReplaceTempView(view)
    spark.sql(f"""
        MERGE INTO {table} AS target
        USING {view} AS correction
        ON target.order_id = correction.order_id AND target.line_no = correction.line_no
        WHEN MATCHED THEN UPDATE SET target.discount_ghs = correction.correct_discount_ghs
    """)
    spark.catalog.dropTempView(view)
