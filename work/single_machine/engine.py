"""The pinned DuckDB: where it is installed, why this version, and the settings every run uses.

DuckDB is installed with pip into work/.deps (ignored by git), outside any
timed run, so download time never counts. The version is checked on import.
"""
import sys
from pathlib import Path

VERSION = "1.5.6"
DEPS = Path(f"/home/jovyan/work/.deps/duckdb-{VERSION}")
# The requirements file pins duckdb==1.5.6, the VERSION above.
INSTALL = (f"docker compose --profile baseline run --rm --entrypoint pip pandas install "
           f"--target {DEPS} -r /home/jovyan/work/single_machine/requirements.txt")
VERSION_REASON = ("1.5.6 rather than 2.0.x: 2.0.0 came out on 2026-10-21 and its migration guide advises "
                  "waiting for patch releases for mission-critical workloads; 1.5 is supported until March 2027 "
                  "(https://duckdb.org/docs/2.0/operations_manual/migration)")
WORK_DIR = Path("/tmp/duckdb_work")    # the database file: on the container's disk, gone with it
SPILL_DIR = Path("/tmp/duckdb_spill")  # what does not fit in memory_limit
THREADS = 2                            # the pandas container's 2 CPUs; the default of every run


def load():
    """Import the pinned DuckDB from work/.deps, or stop saying how to install it."""
    if not DEPS.is_dir():
        sys.exit(f"DuckDB {VERSION} is not installed in {DEPS}. Install it first, outside any timing:\n  {INSTALL}")
    sys.path.insert(0, str(DEPS))
    import duckdb
    if duckdb.__version__ != VERSION:
        sys.exit(f"Found DuckDB {duckdb.__version__} in {DEPS}, expected {VERSION}.")
    return duckdb


def settings(memory_limit, threads=THREADS):
    """The SET statements of every run: below the container's 2 GB, since some operations allocate outside it."""
    return (f"SET memory_limit = '{memory_limit}'", f"SET threads = {threads}",
            f"SET temp_directory = '{SPILL_DIR}'", "SET preserve_insertion_order = false",
            "SET TimeZone = 'UTC'", "SET enable_progress_bar = false")


def describe(memory_limit, threads=THREADS):
    """Report header lines naming the version, how it was installed, why, and the settings."""
    return [f"# DuckDB {VERSION}, installed with: {INSTALL}", f"# {VERSION_REASON}",
            f"# memory_limit {memory_limit}, threads {threads}, preserve_insertion_order false, "
            f"spill folder {SPILL_DIR}, database {WORK_DIR}"]
