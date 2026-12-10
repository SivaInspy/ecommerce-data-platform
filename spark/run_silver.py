"""Command-line entry point for the Silver file-streaming job."""

# ---------------------------------------------------------
# Imports
# ---------------------------------------------------------

from app.services.silver_service import start_silver_stream


# ---------------------------------------------------------
# Main application
# ---------------------------------------------------------

def main():
    """Start the Silver streaming query and block until it is stopped."""

    print("Starting Silver Streaming Job...")

    start_silver_stream()


# ---------------------------------------------------------
# Script entry point
# ---------------------------------------------------------

if __name__ == "__main__":
    main()
