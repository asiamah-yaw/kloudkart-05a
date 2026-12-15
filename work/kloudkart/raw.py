"""Read the raw exports with their explicit schemas: the only way jobs read raw data.

Every job reads through these functions, so every read uses the same schemas,
the same contract check and the same options. Parquet files are first
classified by their footers (kloudkart.contracts); a file that matches no known
schema stops the read with a ContractError instead of being read with nulls in
its missing columns. CSVs are read in PERMISSIVE mode with a corrupt-record
column, so a line that does not fit is kept and counted, never dropped.
"""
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


def read_parquet_shapes(spark, base, shapes):
    """Classify every file under base by its footer, then read each shape with its schema.

    Returns {shape name: DataFrame}. Raises contracts.ContractError if any file
    matches no shape, or if a shape has no files at all.
    """
    groups = contracts.classify(base, shapes)
    frames = {}
    for name, schema in shapes.items():
        files = groups[name]["files"]
        if not files:
            raise contracts.ContractError(f"No {name} files found under {base}.")
        frames[name] = read_files(spark, base, schema, files)
    return frames


def read_clickstream(spark, root):
    """Old- and new-platform clickstream, as {"CLICKSTREAM_OLD": df, "CLICKSTREAM_NEW": df}."""
    return read_parquet_shapes(spark, root / config.CLICKSTREAM_DIR, CLICKSTREAM_SHAPES)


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


def read_promotions(spark, root):
    """Marketing's promotion calendar."""
    return read_csv(spark, root / config.PROMOTIONS_FILE, schemas.PROMOTIONS,
                    {"timestampNTZFormat": schemas.PROMOTIONS_TIME_FORMAT})


def read_corrections(spark, root):
    """Finance's correction list."""
    return read_csv(spark, root / config.CORRECTIONS_FILE, schemas.CORRECTIONS)
