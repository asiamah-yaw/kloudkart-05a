"""Shared code for the Kloud Kart 05A pipeline.

Each module in this package defines one thing once (configuration, schemas,
the Spark session, contract checks, reconciliation, the run log). The job
scripts in work/jobs/ and the checks in work/checks/ import from here.
"""
