import logging
from pyspark.sql.functions import col, sum, desc, year, month

_logger = logging.getLogger(__name__)


def transform_data(df):

    _logger.info("Adding total_amount column...")

    # Task 1: Create total_amount column
    df = df.withColumn(
        "total_amount",
        col("quantity") * col("price")
    )

    df.show()

    # Task 2: Total sales per category
    _logger.info("Total Sales Per Category:")
    category_sales = df.groupBy("category") \
        .agg(sum("total_amount").alias("total_sales")) \
        .orderBy(desc("total_sales"))

    category_sales.show()

    # Task 3: Top customer (highest spending)
    _logger.info("Top Customer:")
    top_customer = df.groupBy("customer_name") \
        .agg(sum("total_amount").alias("total_spent")) \
        .orderBy(desc("total_spent"))

    top_customer.show()

    # Task 4: Most sold product (by quantity)
    _logger.info("Most Sold Product:")
    most_sold_product = df.groupBy("product") \
        .agg(sum("quantity").alias("total_quantity")) \
        .orderBy(desc("total_quantity"))

    most_sold_product.show()

    # Bonus: Extract year and month
    df = df.withColumn("order_year", year("order_date")) \
           .withColumn("order_month", month("order_date"))

    _logger.info("With Year & Month:")
    df.show()

    return df