import pytest
from src.extract import get_spark_session


@pytest.fixture(scope="session")
def spark_session():
    """Provide a SparkSession for tests and stop it when finished."""
    spark = get_spark_session()
    yield spark
    spark.stop()
