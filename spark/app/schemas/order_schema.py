"""Spark schemas for Kafka order payloads and persisted Silver records."""

# ---------------------------------------------------------
# Imports
# ---------------------------------------------------------

from pyspark.sql.types import StructType
from pyspark.sql.types import StructField
from pyspark.sql.types import StringType
from pyspark.sql.types import IntegerType
from pyspark.sql.types import TimestampType


# ---------------------------------------------------------
# Bronze Kafka order schema
# ---------------------------------------------------------

# Kafka JSON carries order_time as text; Silver stores it as a Spark timestamp.
order_schema = StructType([
    StructField("order_id", IntegerType()),
    StructField("customer_id", IntegerType()),
    StructField("customer_name", StringType()),
    StructField("city", StringType()),
    StructField("product_id", StringType()),
    StructField("product_name", StringType()),
    StructField("category", StringType()),
    StructField("price", IntegerType()),
    StructField("payment_method", StringType()),
    StructField("order_time", StringType())
])


# ---------------------------------------------------------
# Silver persisted order schema
# ---------------------------------------------------------

silver_order_schema = StructType([
    StructField("order_id", IntegerType()),
    StructField("customer_id", IntegerType()),
    StructField("customer_name", StringType()),
    StructField("city", StringType()),
    StructField("product_id", StringType()),
    StructField("product_name", StringType()),
    StructField("category", StringType()),
    StructField("price", IntegerType()),
    StructField("payment_method", StringType()),
    StructField("order_time", TimestampType())
])
