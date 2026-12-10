"""Command-line entry point for building Gold analytics."""

# ---------------------------------------------------------
# Imports
# ---------------------------------------------------------

from app.services.gold_service import start_gold_job


# ---------------------------------------------------------
# Main application
# ---------------------------------------------------------

def main():
    """Run the Gold batch job."""

    print("Starting Gold Analytics Job...")

    start_gold_job()

    print("Gold Analytics Job completed successfully.")


# ---------------------------------------------------------
# Script entry point
# ---------------------------------------------------------

if __name__ == "__main__":
    main()
