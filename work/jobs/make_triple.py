"""Make the triple-volume copy of the full history, for the "today and at triple" question (Step 5).

The generator refuses --scale above 2.0 (generate_history.py line 847,
E-044), so triple volume is made by copying the full history's exports three
times into /home/jovyan/data/triple. The history's own files are only read,
never changed: they are evidence.

Copy 1 keeps every id as it is; copies 2 and 3 add "-t2" or "-t3" to every id
that names one event, session or order: event_id, session_id and order_id in
the clickstream, order_id in the order exports and in Finance's corrections.
The same suffix for the same copy everywhere, so:
  - a duplicate pair inside the history stays a pair inside each copy, and
    never matches a row of another copy;
  - an event still names its order, and a correction its order line;
  - customer_id and product_id are unchanged (DR-25's bulk account stays one
    account; the 1,200 products and 74 promotions are the same).
So every count, revenue and discount is exactly 3 times the history's, while
lifts, distinct customers and distinct products are unchanged.

Every source Parquet file is checked against its contract (kloudkart/contracts.py)
before it is copied, and each copy is written with the file's own schema in
the same folder layout, so the pipeline reads the triple copy exactly as it
reads the history. Built-in Arrow functions only, file by file; no Spark
session and no Python function per row.

The report checks: every copy's files and footer rows are exactly 3 times the
history's per contract; no history id already ends with a copy suffix; the
corrections file has 3 times the data lines; the products and promotions files
are byte-for-byte the history's. The copy is derived, not evidence: it is
deleted after Step 5 and the deletion recorded.

Run (spark container; spark-submit only puts pyspark on the path for the shared
schemas, no Spark session is started; refuses if the triple folder exists):
    docker compose exec spark spark-submit /home/jovyan/work/jobs/make_triple.py
Output is also saved to work/reports/make_triple_history.txt.
"""
import csv
import hashlib
import shutil
import sys
import time
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.parquet as pq

from kloudkart import config, contracts, schemas
from kloudkart.checklist import Checklist
from kloudkart.reports import Report

SOURCE, TARGET = "history", "triple"
COPIES = 3
ID_COLUMNS = {config.CLICKSTREAM_DIR: ("event_id", "session_id", "order_id"), config.ORDERS_DIR: ("order_id",)}
CONTRACTS = {
    config.CLICKSTREAM_DIR: {"CLICKSTREAM_OLD": schemas.CLICKSTREAM_OLD, "CLICKSTREAM_NEW": schemas.CLICKSTREAM_NEW},
    config.ORDERS_DIR: {"ORDERS_V1": schemas.ORDERS_V1, "ORDERS_V2": schemas.ORDERS_V2},
}
UNCHANGED = (config.PRODUCTS_FILE, config.PROMOTIONS_FILE)


def suffix(copy):
    """The id ending of a copy: none for copy 1, -t2 and -t3 for the others."""
    return "" if copy == 1 else f"-t{copy}"


def copy_parquet(source, target, folder):
    """Copy every Parquet file of a source folder COPIES times with suffixed ids; return ids already ending in a suffix."""
    clashes = 0
    groups = contracts.classify(source / folder, CONTRACTS[folder])  # stops on any file that fits no contract
    for path in sorted(Path(p) for group in groups.values() for p in group["files"]):
        table = pq.ParquetFile(path).read()  # the file's own columns; folder-name columns stay in the folder name
        codec = pq.read_metadata(path).row_group(0).column(0).compression.lower()
        for column in ID_COLUMNS[folder]:
            for copy in range(2, COPIES + 1):
                clashes += pc.sum(pc.ends_with(table[column], suffix(copy))).as_py() or 0
        relative = path.relative_to(source)
        for copy in range(1, COPIES + 1):
            copied = table
            if copy > 1:
                for column in ID_COLUMNS[folder]:
                    position = copied.schema.get_field_index(column)
                    copied = copied.set_column(position, column,
                                               pc.binary_join_element_wise(copied[column], suffix(copy), ""))
            out = target / relative.parent / f"{path.stem}-copy{copy}{path.suffix}"
            out.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(copied, out, compression=codec)
    return clashes


def copy_corrections(source, target):
    """Finance's corrections, all rows once per copy with suffixed order ids; returns (history lines, triple lines)."""
    with open(source / config.CORRECTIONS_FILE, newline="", encoding="utf-8") as handle:
        rows = list(csv.reader(handle))
    header, lines = rows[0], rows[1:]
    order = header.index("order_id")
    out = target / config.CORRECTIONS_FILE
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(header)
        for copy in range(1, COPIES + 1):
            for line in lines:
                writer.writerow(line[:order] + [line[order] + suffix(copy)] + line[order + 1:])
    return len(lines), sum(1 for _ in open(out, encoding="utf-8")) - 1


def sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def main():
    source, target = config.DATA_ROOT / SOURCE, config.DATA_ROOT / TARGET
    if target.exists():
        sys.exit(f"{target} already exists. It is made once; delete it only through the step 5 clean-up.")
    with Report("make_triple", SOURCE) as report:
        report.line(f"Triple-volume copy of {source} into {target}: {COPIES} copies, ids suffixed in copies 2 and 3")
        checks = Checklist(report)
        started = time.monotonic()
        clashes = {folder: copy_parquet(source, target, folder) for folder in CONTRACTS}
        for name in UNCHANGED:
            (target / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source / name, target / name)
        lines, triple_lines = copy_corrections(source, target)
        report.line(f"  copied in {time.monotonic() - started:.0f} s")

        report.line("\n  Files and footer rows per contract, history and triple:")
        for folder, wanted in CONTRACTS.items():
            before = contracts.classify(source / folder, wanted)
            after = contracts.classify(target / folder, wanted)
            for name in wanted:
                b, a = before[name], after[name]
                report.line(f"    {name:<16} files {len(b['files']):>6,} -> {len(a['files']):>6,}   "
                            f"rows {b['rows']:>12,} -> {a['rows']:>12,}")
                checks.result(len(a["files"]) == COPIES * len(b["files"]) and a["rows"] == COPIES * b["rows"],
                              f"{name}: exactly {COPIES} times the history's files and rows")
        for folder, count in clashes.items():
            checks.result(count == 0, f"{folder}: no history id already ends with a copy suffix ({count})")
        report.line(f"    corrections      data lines {lines:,} -> {triple_lines:,}")
        checks.result(triple_lines == COPIES * lines, f"corrections: exactly {COPIES} times the history's lines")
        for name in UNCHANGED:
            checks.result(sha256(source / name) == sha256(target / name), f"{name}: byte-for-byte the history's")
        report.line("")
        checks.summary()
    sys.exit(checks.exit_code)


if __name__ == "__main__":
    main()
