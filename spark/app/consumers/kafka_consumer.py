"""Kafka source helpers for Spark Structured Streaming."""

# ---------------------------------------------------------
# Imports
# ---------------------------------------------------------

from pyspark.sql import DataFrame

from app.session.spark_session import create_spark_session

from config.settings import KAFKA_BOOTSTRAP_SERVERS
from config.settings import KAFKA_TOPIC


# ---------------------------------------------------------
# Function definitions
# ---------------------------------------------------------

# ---------------------------------------------------------
# Function definitions
# ---------------------------------------------------------

def read_kafka_orders() -> DataFrame:
    """Create a streaming DataFrame subscribed to the configured orders topic.

    Returns:
        DataFrame: Kafka source rows, including key, value, topic, and offset metadata.
    """

    spark = create_spark_session()

    kafka_orders_df = (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BOOTSTRAP_SERVERS
        )
        .option(
            "subscribe",
            KAFKA_TOPIC
        )
        .option("startingOffsets", "earliest")
        .load()
    )

    return kafka_orders_df
