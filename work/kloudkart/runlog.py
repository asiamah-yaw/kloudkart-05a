"""Record every pipeline run and its reconciliation in Iceberg tables (DR-04, DR-28).

ops.run_log is append-only: a run writes "started" when it begins and
"succeeded" or "failed" when it ends. A run with no closing row was stopped
part way (drill 1). ops.reconciliation holds, per run and source, the raw rows
read, the curated rows written and the rejected rows by reason; a source whose
raw rows are not exactly curated + rejected stops the run.
"""
import uuid
from datetime import datetime, timezone

from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from kloudkart.rules import REJECT_REASONS

RUN_LOG_COLUMNS = [
    ("run_id", StringType()), ("job", StringType()), ("dataset", StringType()),
    ("parameters", StringType()), ("status", StringType()), ("logged_at", TimestampType()),
    ("message", StringType()),
]
RECONCILIATION_COLUMNS = [
    ("run_id", StringType()), ("recorded_at", TimestampType()), ("source", StringType()),
    ("measure", StringType()), ("reason", StringType()), ("row_count", LongType()),
]


class ReconciliationError(Exception):
    """A source's raw rows are not exactly its curated rows plus its rejected rows."""


def _schema(columns):
    return StructType([StructField(name, kind) for name, kind in columns])


def _ddl(columns):
    return ", ".join(f"{name} {kind.simpleString().upper()}" for name, kind in columns)


def ensure_tables(spark, tables):
    """Create ops.run_log and ops.reconciliation if they do not exist yet."""
    spark.sql(f"CREATE TABLE IF NOT EXISTS {tables.run_log} ({_ddl(RUN_LOG_COLUMNS)}) USING iceberg")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {tables.reconciliation} ({_ddl(RECONCILIATION_COLUMNS)}) USING iceberg")


class Run:
    """One run of a job: its log rows and the counts that must reconcile."""

    def __init__(self, spark, tables, job, dataset, parameters):
        self.spark = spark
        self.tables = tables
        self.job = job
        self.dataset = dataset
        self.parameters = parameters
        self.run_id = uuid.uuid4().hex
        self._counts = []

    def _log(self, status, message=None):
        row = (self.run_id, self.job, self.dataset, self.parameters, status, datetime.now(timezone.utc), message)
        self.spark.createDataFrame([row], _schema(RUN_LOG_COLUMNS)).writeTo(self.tables.run_log).append()

    def start(self):
        self._log("started")

    def succeed(self):
        self._log("succeeded")

    def fail(self, error):
        """Log the failure with the error's type and text only (never configuration)."""
        self._log("failed", f"{type(error).__name__}: {error}"[:1000])

    def count(self, source, measure, rows, reason=None):
        """Record raw, curated or rejected rows for a source; a rejected count needs a known reason."""
        if measure not in ("raw", "curated", "rejected"):
            raise ValueError(f"Unknown measure '{measure}'.")
        if measure == "rejected" and reason not in REJECT_REASONS:
            raise ValueError(f"Unknown reject reason '{reason}'. Known: {', '.join(REJECT_REASONS)}.")
        self._counts.append((source, measure, reason, int(rows)))

    def check(self, source):
        """Stop the run unless raw = curated + rejected for this source; return the three totals."""
        def total(measure):
            return sum(rows for s, m, _, rows in self._counts if s == source and m == measure)
        raw, curated, rejected = total("raw"), total("curated"), total("rejected")
        if raw != curated + rejected:
            raise ReconciliationError(
                f"{source}: raw {raw:,} is not curated {curated:,} + rejected {rejected:,}")
        return raw, curated, rejected

    def write_reconciliation(self):
        """Append every recorded count to ops.reconciliation."""
        now = datetime.now(timezone.utc)
        rows = [(self.run_id, now, source, measure, reason, count)
                for source, measure, reason, count in self._counts]
        self.spark.createDataFrame(rows, _schema(RECONCILIATION_COLUMNS)).writeTo(self.tables.reconciliation).append()

    def report(self, report):
        """Print the reconciliation: one line per source, measure and reason."""
        report.line(f"  {'source':<14} {'measure':<10} {'reason':<28} {'rows':>14}")
        for source, measure, reason, count in self._counts:
            report.line(f"  {source:<14} {measure:<10} {reason or '':<28} {count:>14,}")
