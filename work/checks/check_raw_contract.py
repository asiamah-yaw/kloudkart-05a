"""Prove every raw export fits its explicit schema before any pipeline reads it.

For one copy of the exports (dev or history) this check:
  1. compares every Parquet file's footer with the known schemas: each file
     must match exactly one (kloudkart.contracts), or the check stops;
  2. confirms each group of files sits in the folder layout it should;
  3. reads each group with Spark using only its explicit schema and confirms
     the row count equals the footers' total, and that every value taken
     from a folder name (year=, ingest_date=, ...) parsed;
  4. reads both CSVs with their explicit schemas in PERMISSIVE mode and
     confirms every data line became a row and no line failed to parse.
It only reads the exports. It exits with status 1 if any check fails.
Output is also saved to work/reports/check_raw_contract_<dataset>.txt.

Run:
    docker compose exec spark spark-submit /home/jovyan/work/checks/check_raw_contract.py --dataset history
"""
import argparse
import sys
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from kloudkart import config, contracts, schemas
from kloudkart.reports import Report
from kloudkart.session import get_spark

# Each Parquet folder, the shapes allowed in it, and the folder-name pattern
# every file of that shape must sit under.
PARQUET_SOURCES = [
    (config.CLICKSTREAM_DIR, {
        "CLICKSTREAM_OLD": (schemas.CLICKSTREAM_OLD, "/year="),
        "CLICKSTREAM_NEW": (schemas.CLICKSTREAM_NEW, "/ingest_date="),
    }),
    (config.ORDERS_DIR, {
        "ORDERS_V1": (schemas.ORDERS_V1, "/export_date="),
        "ORDERS_V2": (schemas.ORDERS_V2, "/export_date="),
    }),
    (str(Path(config.PRODUCTS_FILE).parent), {
        "PRODUCTS": (schemas.PRODUCTS, "/reference/"),
    }),
]

# Each CSV, its schema, and any reader options its values need.
CSV_SOURCES = [
    ("PROMOTIONS", config.PROMOTIONS_FILE, schemas.PROMOTIONS,
     {"timestampNTZFormat": schemas.PROMOTIONS_TIME_FORMAT}),
    ("CORRECTIONS", config.CORRECTIONS_FILE, schemas.CORRECTIONS, {}),
]


class Checks:
    """Writes PASS/FAIL lines to the report and remembers every failure."""

    def __init__(self, report):
        self.report = report
        self.failures = []

    def result(self, passed, message):
        self.report.line(("PASS  " if passed else "FAIL  ") + message)
        if not passed:
            self.failures.append(message)


def check_parquet_group(spark, checks, base, name, schema, layout, group):
    """Check one group of same-shaped files: location, row count, folder values."""
    files, footer_rows = group["files"], group["rows"]
    if not files:
        checks.result(False, f"{name}: no files found")
        return

    misplaced = [f for f in files if layout not in f]
    checks.result(not misplaced, f"{name}: {len(files):,} file(s), all under '{layout}'"
                  + (f"; {len(misplaced)} are not, e.g. {misplaced[0]}" if misplaced else ""))

    frame = spark.read.schema(schema).option("basePath", str(base)).parquet(*files)
    folder_columns = [c for c in schema.fieldNames() if c in contracts.PARTITION_COLUMNS]
    totals = frame.agg(
        F.count(F.lit(1)).alias("rows"),
        *[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in folder_columns],
    ).first()

    checks.result(totals["rows"] == footer_rows,
                  f"{name}: Spark read {totals['rows']:,} rows; the footers say {footer_rows:,}")
    for column in folder_columns:
        checks.result(totals[column] == 0,
                      f"{name}: '{column}' from the folder name parsed on every row ({totals[column]:,} failed)")


def check_csv(spark, checks, root, name, relative_path, schema, options):
    """Read a CSV with its schema; every line must become a row, none corrupt."""
    path = root / relative_path
    with open(path, encoding="utf-8") as handle:
        data_lines = sum(1 for _ in handle) - 1  # minus the header line

    with_corrupt = StructType(schema.fields + [StructField(schemas.CORRUPT_RECORD, StringType())])
    frame = (
        spark.read.schema(with_corrupt)
        .option("header", True)
        .option("enforceSchema", False)  # header names must match the schema
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", schemas.CORRUPT_RECORD)
        .options(**options)
        .csv(str(path))
        .cache()  # Spark needs the rows cached before filtering on the corrupt column
    )
    rows = frame.count()
    corrupt = frame.filter(F.col(schemas.CORRUPT_RECORD).isNotNull())
    corrupt_count = corrupt.count()

    checks.result(rows == data_lines, f"{name}: {rows:,} rows read from {data_lines:,} data lines")
    checks.result(corrupt_count == 0, f"{name}: {corrupt_count:,} lines did not fit the schema")
    for row in corrupt.select(schemas.CORRUPT_RECORD).limit(5).collect():
        checks.report.line(f"      unparsed line: {row[schemas.CORRUPT_RECORD]}")
    frame.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True)
    args = parser.parse_args()

    root = config.dataset_root(args.dataset)
    spark = get_spark("check_raw_contract")

    with Report("check_raw_contract", args.dataset, spark.version) as report:
        checks = Checks(report)
        report.line(f"Raw contract check of {root}")

        for folder, shapes in PARQUET_SOURCES:
            base = root / folder
            try:
                groups = contracts.classify(base, {n: schema for n, (schema, _) in shapes.items()})
            except contracts.ContractError as error:
                checks.result(False, str(error))
                continue
            checks.result(True, f"{folder}: every Parquet file matches exactly one expected schema")
            for name, (schema, layout) in shapes.items():
                check_parquet_group(spark, checks, base, name, schema, layout, groups[name])

        for name, relative_path, schema, options in CSV_SOURCES:
            check_csv(spark, checks, root, name, relative_path, schema, options)

        report.line()
        report.line(f"{len(checks.failures)} check(s) failed." if checks.failures else "All checks passed.")

    spark.stop()
    if checks.failures:
        sys.exit(1)


if __name__ == "__main__":
    main()
