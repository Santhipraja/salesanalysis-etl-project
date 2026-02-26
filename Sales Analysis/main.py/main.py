import argparse
import logging
import os
import sys

# Ensure the workspace root is on the import path so that the `src` package
# can be imported regardless of the current working directory. When running
# the script directly (e.g. `python main.py/main.py`) Python's module search
# path does not include the parent folder, so the `src` package isn't found.
#
# We compute the absolute path to the workspace root (one level up from this
# script) and prepend it to sys.path. Alternatively you could run the module
# with `python -m main.main` from the workspace root or install the package.
root = os.path.abspath(os.path.join(os.path.dirname(__file__), os.pardir))
if root not in sys.path:
    sys.path.insert(0, root)

from src.extract import get_spark_session, extract_data
from src.transform import transform_data

# basic logging configuration for CLI
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
_logger = logging.getLogger(__name__)


def parse_args():
    parser = argparse.ArgumentParser(
        description="Run the ecommerce ETL pipeline."
    )
    parser.add_argument(
        "--data-file",
        dest="data_file",
        default="order_data.csv",
        help="name of the CSV file under ./data/ to process",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    spark = get_spark_session()

    try:
        df = extract_data(spark, filename=args.data_file)
        _logger.info("Starting transformation")
        transform_data(df)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()