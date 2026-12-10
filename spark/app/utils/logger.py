"""Shared logging configuration for Spark application modules."""

# ---------------------------------------------------------
# Imports
# ---------------------------------------------------------

import logging


# ---------------------------------------------------------
# Logging configuration
# ---------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)


# ---------------------------------------------------------
# Application logger
# ---------------------------------------------------------

logger = logging.getLogger("spark")
