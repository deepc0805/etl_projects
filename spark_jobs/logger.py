import logging
import os


def setup_logger():


    # Project root directory
    project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

    # logs/ folder
    log_directory = os.path.join(project_root, "logs")

    # Create logs folder if it doesn't exist
    os.makedirs(log_directory, exist_ok=True)

    # Full log file path
    log_file = os.path.join(log_directory, "pipeline.log")

    # Configure logging
    logging.basicConfig(
        filename=log_file,
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        force=True
    )