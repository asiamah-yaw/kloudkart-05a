"""Compare raw Parquet files with the expected schemas before Spark reads them.

Given an explicit schema, Spark fills a column that is missing from a file with
nulls and carries on: that is how a changed export becomes silently wrong
numbers. So every file's footer (the columns and types its writer stored) is
compared with the known contracts first. Each file must match exactly one, and
any file that matches none stops the job with a message naming it.
"""
from pathlib import Path

import pyarrow.parquet as pq
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    TimestampNTZType,
    TimestampType,
)

from kloudkart import schemas

# Each Parquet type found in the footers (E-024), as the Spark type it means.
# A type not listed here is unknown and stops the check.
ARROW_TO_SPARK = {
    "string": StringType(),
    "int32": IntegerType(),
    "int64": LongType(),
    "double": DoubleType(),
    "decimal128(12, 2)": schemas.MONEY,
    "timestamp[us, tz=UTC]": TimestampType(),
    "timestamp[us]": TimestampNTZType(),
    "date32[day]": DateType(),
}

# Columns that come from folder names (year=2024/), not from inside the files.
PARTITION_COLUMNS = {"year", "month", "ingest_date", "export_date"}


class ContractError(Exception):
    """A raw file does not match any expected schema."""


def footer_columns(path):
    """Return a file's columns as (name, Spark type) pairs, and its row count."""
    metadata = pq.read_metadata(path)
    columns = []
    for field in metadata.schema.to_arrow_schema():
        spark_type = ARROW_TO_SPARK.get(str(field.type))
        if spark_type is None:
            raise ContractError(f"{path}: column '{field.name}' has type {field.type}, which no contract expects.")
        columns.append((field.name, spark_type))
    return tuple(columns), metadata.num_rows


def file_columns(schema):
    """The (name, type) pairs a file must contain: the schema minus folder-name columns."""
    return tuple((f.name, f.dataType) for f in schema.fields if f.name not in PARTITION_COLUMNS)


def classify(folder, contracts):
    """Group every Parquet file under a folder by the one contract it matches.

    contracts maps a name to a schema, e.g. {"ORDERS_V1": schemas.ORDERS_V1}.
    Returns {name: {"files": [paths], "rows": total rows from the footers}}.
    Raises ContractError listing every file that does not match exactly one.
    """
    expected = {name: file_columns(schema) for name, schema in contracts.items()}
    groups = {name: {"files": [], "rows": 0} for name in contracts}
    unmatched = []
    for path in sorted(Path(folder).rglob("*.parquet")):
        columns, rows = footer_columns(path)
        matches = [name for name, wanted in expected.items() if wanted == columns]
        if len(matches) != 1:
            found = ", ".join(f"{n} {t.simpleString()}" for n, t in columns)
            unmatched.append(f"{path} matches {matches or 'no contract'}. Its columns: {found}")
            continue
        groups[matches[0]]["files"].append(str(path))
        groups[matches[0]]["rows"] += rows
    if unmatched:
        raise ContractError("Files that do not match exactly one expected schema:\n  " + "\n  ".join(unmatched))
    return groups
