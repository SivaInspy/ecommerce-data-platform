"""
Spark Application Configuration

Runtime constants for Spark jobs; relative paths resolve from the working directory.
"""

# ---------------------------------------------------------
# Spark application settings
# ---------------------------------------------------------

# Spark application name shown in the Spark UI and logs.
APP_NAME = "RealTimeECommerce"

# Log level used by Spark sessions.
LOG_LEVEL = "ERROR"


# ---------------------------------------------------------
# Kafka connection settings
# ---------------------------------------------------------

# Host-side Kafka listener; use a container-reachable address when Spark runs in Docker.
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"

# Kafka topic containing JSON order messages.
KAFKA_TOPIC = "orders"


# ---------------------------------------------------------
# Streaming checkpoint locations
# ---------------------------------------------------------

# Checkpoint locations retain query offsets/state and should be reused on restart.
BRONZE_CHECKPOINT_LOCATION = "app/data/checkpoint/checkpoint_bronze"

SILVER_CHECKPOINT_LOCATION = "app/data/checkpoint/checkpoint_silver"

GOLD_CHECKPOINT_LOCATION = "app/data/checkpoint/checkpoint_gold"


# ---------------------------------------------------------
# Data storage paths
# ---------------------------------------------------------

# Data paths are relative to the Spark working directory.
BRONZE_PATH = "app/data/bronze"

SILVER_PATH = "app/data/silver"

QUARANTINE_PATH = "app/data/quarantine"
