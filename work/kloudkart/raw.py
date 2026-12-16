"""Read the raw exports with their explicit schemas: the only way jobs read raw data.

Every job reads through these functions, so every read uses the same schemas,
the same contract check and the same options. Every file under a source folder
is first checked on disk (kloudkart.contracts): its type, its folder and its
footer's columns; a file that does not fit stops the read with a
ContractError instead of being read with nulls in its missing columns. A job
may then read only some folders (the one-month reprocess), but the check
always covers every file. CSVs are read in PERMISSIVE mode with a
corrupt-record column, so a line that does not fit is kept and counted, never
dropped; strict() then stops the job if there is any.
"""
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from kloudkart import config, contracts, schemas

CLICKSTREAM_SHAPES = {
    "CLICKSTREAM_OLD": schemas.CLICKSTREAM_OLD,
    "CLICKSTREAM_NEW": schemas.CLICKSTREAM_NEW,
}
ORDER_SHAPES = {
    "ORDERS_V1": schemas.ORDERS_V1,
    "ORDERS_V2": schemas.ORDERS_V2,
}


def read_files(spark, base, schema, files):
    """Read Parquet files with an explicit schema; folder names below base become columns."""
    return spark.read.schema(schema).option("basePath", str(base)).parquet(*files)


def read_parquet_shapes(spark, base, shapes, keep=None):
    """Check every file under base, then read each shape with its schema.

    Returns {shape name: DataFrame}. Raises contracts.ContractError if any file
    does not fit. Without keep, a shape with no files at all also stops the
    read. With keep, a function of a file's folder below base (for example
    "ingest_date=2026-02-03" or "year=2025/month=07") saying whether to read
    it, only those files are read, and a shape with none of them is left out
    of the result.
    """
    groups = contracts.classify(base, shapes)
    frames = {}
    for name, schema in shapes.items():
        files = groups[name]["files"]
        if keep is not None:
            files = [f for f in files if keep(Path(f).relative_to(base).parent.as_posix())]
            if not files:
                continue
        elif not files:
            raise contracts.ContractError(f"No {name} files found under {base}.")
        frames[name] = read_files(spark, base, schema, files)
    if not frames:
        raise contracts.ContractError(f"No files under {base} in the folders asked for.")
    return frames


def read_clickstream(spark, root, keep=None):
    """Old- and new-platform clickstream, as {"CLICKSTREAM_OLD": df, "CLICKSTREAM_NEW": df}; keep: see read_parquet_shapes."""
    return read_parquet_shapes(spark, root / config.CLICKSTREAM_DIR, CLICKSTREAM_SHAPES, keep)


def read_orders(spark, root):
    """Both order export versions, as {"ORDERS_V1": df, "ORDERS_V2": df}."""
    return read_parquet_shapes(spark, root / config.ORDERS_DIR, ORDER_SHAPES)


def read_products(spark, root):
    """The product catalogue."""
    base = (root / config.PRODUCTS_FILE).parent
    return read_parquet_shapes(spark, base, {"PRODUCTS": schemas.PRODUCTS})["PRODUCTS"]


def read_csv(spark, path, schema, options=None):
    """Read a CSV with its schema plus a corrupt-record column (PERMISSIVE mode).

    The header line must name the schema's columns in order (enforceSchema off).
    Filter on the corrupt-record column only after caching the result: Spark
    refuses that filter on an uncached CSV read.
    """
    with_corrupt = StructType(schema.fields + [StructField(schemas.CORRUPT_RECORD, StringType())])
    return (
        spark.read.schema(with_corrupt)
        .option("header", True)
        .option("enforceSchema", False)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", schemas.CORRUPT_RECORD)
        .options(**(options or {}))
        .csv(str(path))
    )


def strict(frame, name):
    """A CSV read's rows without the corrupt-record column, after stopping if any line did not fit.

    A line that does not fit the schema means the export itself must be fixed;
    the pipeline never guesses what it meant. The frame is cached first, as
    Spark requires before filtering on the corrupt-record column.
    """
    frame = frame.cache()
    corrupt = frame.filter(F.col(schemas.CORRUPT_RECORD).isNotNull()).count()
    if corrupt:
        raise ValueError(f"{name} has {corrupt} line(s) that do not fit its schema; "
                         "the export must be fixed before it is used.")
    return frame.drop(schemas.CORRUPT_RECORD)


def read_promotions(spark, root):
    """Marketing's promotion calendar."""
    return read_csv(spark, root / config.PROMOTIONS_FILE, schemas.PROMOTIONS,
                    {"timestampNTZFormat": schemas.PROMOTIONS_TIME_FORMAT})


def read_corrections(spark, root):
    """Finance's correction list."""
    return read_csv(spark, root / config.CORRECTIONS_FILE, schemas.CORRECTIONS)
