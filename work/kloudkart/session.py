"""One way to build the Spark session, so every job runs with the same settings."""
from pyspark.sql import SparkSession

from kloudkart import config


def get_spark(app_name):
    """Return the Spark session for a job, with the project's fixed settings applied."""
    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.session.timeZone", config.SESSION_TIME_ZONE)
        .getOrCreate()
    )
    # Spark's INFO messages (one per file read) bury the job's own output.
    # WARN keeps warnings and errors, and the Spark UI still has the details.
    spark.sparkContext.setLogLevel("WARN")
    return spark
