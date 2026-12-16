"""Finance's correction list, applied to the curated order lines as its own commit (DR-26, DR-31, DR-37).

prepare() is a pure transform: it decides which corrections apply and which
leave, with their reasons. apply() is the one write: a MERGE that sets each
corrected line's discount to Finance's amount and its correction_reason to
Finance's reason, both from the same correction row, as a separate Iceberg
commit, so the snapshot before it still shows the discounts as recorded.
applied() does the same to a frame of lines, for the month reprocess, which
writes a month in one commit.

Mid-lab requirement M2 (DR-37): every corrected line says why. The reason is
Finance's text exactly as given (never trimmed or mapped); a line that was not
corrected has NULL. A correction to apply whose reason is missing or blank
stops the job (require_reasons): the export must be fixed, as with any line
that does not fit its schema.
"""
from pathlib import PurePath

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from kloudkart import clean_orders, config, rejects

SOURCE = "corrections"
SOURCE_FILE = PurePath(config.CORRECTIONS_FILE).name
KEY = ["order_id", "line_no"]
REASON = "correction_reason"  # DR-37: Finance's reason on a corrected line, NULL otherwise
REASON_COMMENT = "Reason Finance gave for the corrected discount, as given; NULL when the line was not corrected (DR-37)"
# The curated order_lines table, in this column order: the cleaned columns, then the reason.
ORDER_LINE_COLUMNS = clean_orders.COLUMNS + [REASON]

# What a rejected correction keeps: every column of the file.
READ_COLUMNS = ["order_id", "line_no", "correct_discount_ghs", "reason", "raised_on"]
SHOWN_BLANK = 10  # blank reasons named in the error, at most


def _key():
    """A rejected correction's key: order_id:line_no."""
    return F.concat_ws(":", F.col("order_id"), F.col("line_no").cast("string"))


def prepare(corrections, order_lines, run_id):
    """(corrections to apply, one per line, with discount and reason from the same row; rejected rows)."""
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


def blank_reason(column="reason"):
    """True where a reason is missing, empty or only spaces."""
    return F.col(column).isNull() | (F.trim(F.col(column)) == "")


def require_reasons(applicable):
    """Stop if any correction to apply has a missing or blank reason, naming the lines (DR-37)."""
    blank = applicable.filter(blank_reason()).select(*KEY).orderBy(*KEY)
    count = blank.count()
    if count:
        shown = ", ".join(f"{r['order_id']}/{r['line_no']}" for r in blank.limit(SHOWN_BLANK).collect())
        raise ValueError(f"{count} correction(s) to apply have no reason (first: {shown}). Finance's file "
                         "must be fixed before it is used; no reason is invented.")


def with_reason_column(lines):
    """Order lines as the curated table holds them: the cleaned columns and an empty reason column."""
    return lines.withColumn(REASON, F.lit(None).cast(StringType())).select(*ORDER_LINE_COLUMNS)


def applied(lines, applicable):
    """Cleaned order lines with Finance's corrections applied: discount and reason from the same correction."""
    corrections = applicable.select(*KEY, "correct_discount_ghs", F.col("reason").alias(REASON))
    return (lines.join(corrections, KEY, "left")
            .withColumn("discount_ghs", F.coalesce(F.col("correct_discount_ghs"), F.col("discount_ghs")))
            .select(*ORDER_LINE_COLUMNS))


def apply(spark, applicable, table):
    """MERGE Finance's amounts and reasons into the order lines: one commit, nothing else changes (DR-31, DR-37)."""
    view = "_kloudkart_corrections"
    applicable.createOrReplaceTempView(view)
    spark.sql(f"""
        MERGE INTO {table} AS target
        USING {view} AS correction
        ON target.order_id = correction.order_id AND target.line_no = correction.line_no
        WHEN MATCHED THEN UPDATE SET
            target.discount_ghs = correction.correct_discount_ghs,
            target.{REASON} = correction.reason
    """)
    spark.catalog.dropTempView(view)
