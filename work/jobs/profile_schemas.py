"""Group every Parquet file in an export copy by the schema stored in it.

Reads only each file's footer (the column names, types and row count the
writer stored at the end of a Parquet file), never the rows. Files with the
same columns and types fall into one group, so a change of shape between files
shows up as more than one group. CSV files are summarised by their header line.

Run inside the container:
    docker compose exec spark python /home/jovyan/work/jobs/profile_schemas.py --dataset dev
"""
import argparse
from collections import defaultdict

import pyarrow.parquet as pq

from kloudkart import config


def read_footer(path):
    """Return (columns as (name, type) pairs, row count) from a Parquet footer."""
    metadata = pq.read_metadata(path)
    schema = metadata.schema.to_arrow_schema()
    columns = tuple((field.name, str(field.type)) for field in schema)
    return columns, metadata.num_rows


def profile_parquet_folder(root, folder):
    """Print each distinct schema in a folder, with its file and row counts."""
    groups = defaultdict(list)  # columns -> [(file path, rows)]
    for path in sorted((root / folder).rglob("*.parquet")):
        columns, rows = read_footer(path)
        groups[columns].append((path.relative_to(root), rows))

    total_files = sum(len(files) for files in groups.values())
    total_rows = sum(rows for files in groups.values() for _, rows in files)
    print(f"\n== {folder}: {total_files:,} files, {total_rows:,} rows, {len(groups)} distinct schema(s)")
    for number, (columns, files) in enumerate(groups.items(), start=1):
        rows = sum(r for _, r in files)
        print(f"\n  schema {number}: {len(files):,} files, {rows:,} rows")
        print(f"    first file: {files[0][0]}")
        print(f"    last file:  {files[-1][0]}")
        for name, dtype in columns:
            print(f"      {name:<28} {dtype}")


def print_csv_header(root, relative_path):
    """Print the header line and the number of data lines of a CSV file."""
    path = root / relative_path
    with open(path, encoding="utf-8") as handle:
        header = handle.readline().rstrip("\n")
        data_lines = sum(1 for _ in handle)
    print(f"\n== {relative_path}: {data_lines:,} data lines")
    print(f"    header: {header}")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True)
    args = parser.parse_args()

    root = config.dataset_root(args.dataset)
    print(f"Schema profile of {root}")
    profile_parquet_folder(root, config.CLICKSTREAM_DIR)
    profile_parquet_folder(root, config.ORDERS_DIR)

    columns, rows = read_footer(root / config.PRODUCTS_FILE)
    print(f"\n== {config.PRODUCTS_FILE}: {rows:,} rows")
    for name, dtype in columns:
        print(f"      {name:<28} {dtype}")

    print_csv_header(root, config.PROMOTIONS_FILE)
    print_csv_header(root, config.CORRECTIONS_FILE)


if __name__ == "__main__":
    main()
