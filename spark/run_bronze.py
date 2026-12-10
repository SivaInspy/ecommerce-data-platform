"""Command-line entry point for the Kafka-to-Bronze streaming job."""

# ---------------------------------------------------------
# Imports
# ---------------------------------------------------------

from app.services.streaming_service import start_bronze_stream


# ---------------------------------------------------------
# Main application
# ---------------------------------------------------------

def main():
    """Start the streaming query and block until it is stopped."""

    print("Starting Spark Streaming Consumer...")

    start_bronze_stream()


# ---------------------------------------------------------
# Script entry point
# ---------------------------------------------------------

if __name__ == "__main__":
    main()
