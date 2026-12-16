"""The single-machine alternative to the Spark pipeline, on DuckDB (measurement M2).

The same approved rules as the Spark pipeline, applied to the same raw exports
in SQL, so the "is Spark justified?" question is answered against a job that
gives the same answer. One module per job:

  engine.py          the pinned DuckDB: where it is installed, and its settings
  read.py            the contract check, declared types, SQL reading each raw export
  clean.py           events, order lines, corrections, and the reconciliation
  outputs.py         the figures compared with the Spark pipeline's
  spark_rounding.py  baselines and lifts rounded exactly as Spark rounds them

Run through work/jobs/duckdb_rebuild.py.
"""
