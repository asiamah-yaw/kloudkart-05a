"""Check the raw export files on disk before Spark reads them: their folders, their types and their columns.

Given an explicit schema, Spark fills a column that is missing from a file with
nulls and carries on, and it reads only the files it is given: that is how a
changed export becomes silently wrong numbers, or a new file is silently
ignored. So every file found under a source folder is checked first, on disk,
before any Spark read:

  - its type: under clickstream/ and orders/ every file must be Parquet;
  - its place: the folders between the source folder and the file must match
    the source's layout (for example export_date=YYYY-MM-DD), since columns
    such as export_date are read from those folder names;
  - its columns: the file's footer (the columns and types its writer stored)
    must match exactly one known schema.

Every file that breaks a rule is listed, and the job stops.
"""
import re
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

from kloudkart import config, schemas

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

# The folders allowed between a source folder and its files, as the generator
# writes them (E-022, E-024). Each layout is a tuple of patterns, one per
# folder level; () means the files sit directly in the source folder.
DAY = r"\d{4}-\d{2}-\d{2}"
FOLDER_LAYOUTS = {
    config.CLICKSTREAM_DIR: ((rf"ingest_date={DAY}",), (r"year=\d{4}", r"month=\d{2}")),
    config.ORDERS_DIR: ((rf"export_date={DAY}",),),
    Path(config.PRODUCTS_FILE).parent.name: ((),),
}
# Source folders that must hold Parquet files only. The reference folder also
# holds promotions.csv, which is read and checked as a CSV (kloudkart/raw.py).
PARQUET_ONLY = {config.CLICKSTREAM_DIR, config.ORDERS_DIR}


class ContractError(Exception):
    """A raw file is not where, or not what, the expected exports are."""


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


def layout_problems(folder):
    """Every file under a source folder that has the wrong type or sits in an unexpected folder.

    Works on the files found on disk, so a file Spark would never be asked to
    read (a CSV dropped beside the exports, a file in a misnamed folder) is
    still found.
    """
    folder = Path(folder)
    if folder.name not in FOLDER_LAYOUTS:
        raise ContractError(f"No folder layout is defined for {folder}.")
    layouts = FOLDER_LAYOUTS[folder.name]
    expected = " or ".join("/".join(layout) or "(directly in the folder)" for layout in layouts)
    problems = []
    for path in sorted(p for p in folder.rglob("*") if p.is_file()):
        if path.suffix != ".parquet":
            if folder.name in PARQUET_ONLY:
                problems.append(f"{path} is not a Parquet file; only Parquet exports belong in {folder}")
            continue
        levels = path.relative_to(folder).parts[:-1]
        if not any(len(levels) == len(layout) and all(re.fullmatch(pattern, level)
                                                      for pattern, level in zip(layout, levels))
                   for layout in layouts):
            problems.append(f"{path} sits in '{'/'.join(levels) or '(directly in the folder)'}', "
                            f"which is not an expected folder ({expected})")
    return problems


def nearest_difference(columns, expected):
    """How a file's columns differ from the contract they are closest to, in plain text.

    columns is the file's (name, type) pairs; expected maps a contract name to
    its pairs. The nearest contract shares the most (name, type) pairs; a tie
    goes to the first. Example: "nearest ORDERS_V1: missing customer_id;
    unexpected customer_ref (bigint)".
    """
    name = max(expected, key=lambda n: len(set(columns) & set(expected[n])))
    found, wanted = dict(columns), dict(expected[name])
    parts = [f"missing {c}" for c in wanted if c not in found]
    parts += [f"unexpected {c} ({t.simpleString()})" for c, t in found.items() if c not in wanted]
    parts += [f"{c} expected {wanted[c].simpleString()}, found {found[c].simpleString()}"
              for c in wanted if c in found and found[c] != wanted[c]]
    return f"nearest {name}: " + ("; ".join(parts) or "same columns in another order")


def classify(folder, contracts):
    """Group every Parquet file under a source folder by the one contract it matches.

    contracts maps a name to a schema, e.g. {"ORDERS_V1": schemas.ORDERS_V1}.
    Returns {name: {"files": [paths], "rows": total rows from the footers}}.
    Raises ContractError listing every file of the wrong type or in an
    unexpected folder, and every Parquet file that does not match exactly one
    contract.
    """
    problems = layout_problems(folder)
    expected = {name: file_columns(schema) for name, schema in contracts.items()}
    groups = {name: {"files": [], "rows": 0} for name in contracts}
    for path in sorted(Path(folder).rglob("*.parquet")):
        columns, rows = footer_columns(path)
        matches = [name for name, wanted in expected.items() if wanted == columns]
        if len(matches) != 1:
            found = ", ".join(f"{n} {t.simpleString()}" for n, t in columns)
            nearest = "" if matches else f" {nearest_difference(columns, expected)}."
            problems.append(f"{path} matches {matches or 'no contract'}.{nearest} Its columns: {found}")
            continue
        groups[matches[0]]["files"].append(str(path))
        groups[matches[0]]["rows"] += rows
    if problems:
        raise ContractError("Raw files that do not fit the expected exports:\n  " + "\n  ".join(problems))
    return groups
