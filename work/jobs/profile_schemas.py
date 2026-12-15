"""Group every Parquet file in an export copy by the schema stored in it.

Reads only each file's footer (the column names, types and row count the
writer stored at the end of a Parquet file), never the rows. Files with the
same columns and types fall into one group, so a change of shape between files
shows up as more than one group. CSV files are summarised by their header line.

It prints the Parquet type names exactly as stored, before any translation to
Spark types. That is why it reads footers itself rather than through
kloudkart.contracts, which translates the types and needs spark-submit.

Run inside the container:
    docker compose exec spark python /home/jovyan/work/jobs/profile_schemas.py --dataset history
Output is also saved to work/reports/profile_schemas_<dataset>.txt.
"""
import argparse
from collections import defaultdict

import pyarrow.parquet as pq

from kloudkart import config
from kloudkart.reports import Report


def read_footer(path):
    """Return (columns as (name, stored type) pairs, row count) from a Parquet footer."""
    metadata = pq.read_metadata(path)
    schema = metadata.schema.to_arrow_schema()
    columns = tuple((field.name, str(field.type)) for field in schema)
    return columns, metadata.num_rows


def profile_parquet_folder(report, root, folder):
    """Write each distinct schema in a folder, with its file and row counts."""
    groups = defaultdict(list)  # columns -> [(file path, rows)]
    for path in sorted((root / folder).rglob("*.parquet")):
        columns, rows = read_footer(path)
        groups[columns].append((path.relative_to(root), rows))

    total_files = sum(len(files) for files in groups.values())
    total_rows = sum(rows for files in groups.values() for _, rows in files)
    report.line(f"\n== {folder}: {total_files:,} files, {total_rows:,} rows, {len(groups)} distinct schema(s)")
    for number, (columns, files) in enumerate(groups.items(), start=1):
        rows = sum(r for _, r in files)
        report.line(f"\n  schema {number}: {len(files):,} file(s), {rows:,} rows")
        report.line(f"    first file: {files[0][0]}")
        report.line(f"    last file:  {files[-1][0]}")
        for name, dtype in columns:
            report.line(f"      {name:<28} {dtype}")


def describe_csv(report, root, relative_path):
    """Write the header line and the number of data lines of a CSV file."""
    path = root / relative_path
    with open(path, encoding="utf-8") as handle:
        header = handle.readline().rstrip("\n")
        data_lines = sum(1 for _ in handle)
    report.line(f"\n== {relative_path}: {data_lines:,} data lines")
    report.line(f"    header: {header}")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True)
    args = parser.parse_args()

    root = config.dataset_root(args.dataset)
    with Report("profile_schemas", args.dataset) as report:
        report.line(f"Schema profile of {root}")
        profile_parquet_folder(report, root, config.CLICKSTREAM_DIR)
        profile_parquet_folder(report, root, config.ORDERS_DIR)

        columns, rows = read_footer(root / config.PRODUCTS_FILE)
        report.line(f"\n== {config.PRODUCTS_FILE}: {rows:,} rows")
        for name, dtype in columns:
            report.line(f"      {name:<28} {dtype}")

        describe_csv(report, root, config.PROMOTIONS_FILE)
        describe_csv(report, root, config.CORRECTIONS_FILE)


if __name__ == "__main__":
    main()
