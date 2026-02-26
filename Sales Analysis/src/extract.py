import os
import logging
from pathlib import Path
from pyspark.sql import SparkSession

# configure module-level logger
_logger = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

# singleton for SparkSession to avoid multiple local contexts
_spark_instance = None

def get_spark_session():
    """Return a cached SparkSession, creating it on first call."""
    global _spark_instance
    if _spark_instance is None:
        _spark_instance = SparkSession.builder \
            .appName("Ecommerce ETL Task") \
            .master("local[*]") \
            .getOrCreate()
        _spark_instance.sparkContext.setLogLevel("ERROR")
    return _spark_instance


def extract_data(spark, filename: str = "order_data.csv"):
    """Read the orders CSV into a DataFrame.

    Parameters
    ----------
    spark : SparkSession
        Active Spark session to use for reading.
    filename : str, optional
        Name of the CSV file under the repository's ``data`` folder.  Defaults
        to ``order_data.csv`` which matches the workspace contents.

    Returns
    -------
    pyspark.sql.DataFrame
        The loaded dataset.

    Raises
    ------
    FileNotFoundError
        If the expected CSV file does not exist.
    Exception
        Any error raised by Spark while loading.
    """

    # construct path relative to project root rather than depending on cwd
    project_root = Path(__file__).parent.parent
    file_path = project_root / "data" / filename

    _logger.info("Reading file from: %s", file_path)

    if not file_path.exists():
        msg = f"Data file not found: {file_path}"
        _logger.error(msg)
        raise FileNotFoundError(msg)

    try:
        df = spark.read \
            .option("header", "true") \
            .option("inferSchema", "true") \
            .option("sep", ",") \
            .csv(str(file_path))

        _logger.info("Columns: %s", df.columns)
        df.show()
        return df
    except Exception as exc:
        _logger.exception("Failed to read CSV")
        raise
