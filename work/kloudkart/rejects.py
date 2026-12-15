"""The rejected-rows table: one place for every raw row that leaves the pipeline (DR-28).

Each rejected row keeps its source, its reason code (one of rules.REJECT_REASONS),
its key, the run that rejected it, the raw file it came from, and its cleaned
values as JSON. The raw file is never modified, so the original row can always
be read back from it.
"""
from pyspark.sql import functions as F

from kloudkart.rules import REJECT_REASONS
from kloudkart.tables import PARTITIONS

REJECTED_DDL = ("source STRING, reason STRING, record_key STRING, run_id STRING, "
                "source_file STRING, row_json STRING")


def ensure_table(spark, tables):
    """Create the rejected-rows table if it does not exist yet."""
    spark.sql(f"CREATE TABLE IF NOT EXISTS {tables.rejected} ({REJECTED_DDL}) "
              f"USING iceberg PARTITIONED BY ({PARTITIONS['rejected']})")


def rows(frame, source, reason, key, run_id, columns):
    """Shape rows leaving the pipeline for one reason into the rejected-rows layout."""
    if reason not in REJECT_REASONS:
        raise ValueError(f"Unknown reject reason '{reason}'. Known: {', '.join(REJECT_REASONS)}.")
    return frame.select(
        F.lit(source).alias("source"),
        F.lit(reason).alias("reason"),
        key.alias("record_key"),
        F.lit(run_id).alias("run_id"),
        F.col("source_file"),
        F.to_json(F.struct(*columns)).alias("row_json"),
    )


def replace_source(rejected, table, source):
    """Replace one source's rejected rows in one commit, clearing them even when there are none now."""
    rejected.writeTo(table).overwrite(F.col("source") == source)


def counts_by_reason(spark, table, source):
    """{reason: rows} for one source, read back from the table that was written."""
    counted = spark.table(table).filter(F.col("source") == source).groupBy("reason").count().collect()
    return {row["reason"]: row["count"] for row in counted}
