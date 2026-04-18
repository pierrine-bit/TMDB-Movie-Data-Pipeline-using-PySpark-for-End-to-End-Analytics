import logging
import os
from logging.handlers import RotatingFileHandler


def setup_logger(name: str = "tmdb_pipeline", level: int = logging.INFO):
    """
    Configure and return a reusable pipeline logger.

    Features:
    - Rotating log file (prevents huge files)
    - Console + file logging
    - No duplicate handlers
    - Configurable log level
    """

    os.makedirs("logs", exist_ok=True)

    logger = logging.getLogger(name)

    # Prevent duplicate handlers
    if logger.handlers:
        return logger

    logger.setLevel(level)
    logger.propagate = False

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
    )

    # =========================
    # FILE HANDLER (ROTATING)
    # =========================
    file_handler = RotatingFileHandler(
        "logs/pipeline.log",
        maxBytes=5 * 1024 * 1024,   # 5 MB
        backupCount=3,              # keep last 3 logs
        encoding="utf-8"
    )
    file_handler.setLevel(level)
    file_handler.setFormatter(formatter)

    # =========================
    # CONSOLE HANDLER
    # =========================
    console_handler = logging.StreamHandler()
    console_handler.setLevel(level)
    console_handler.setFormatter(formatter)

    # =========================
    # ADD HANDLERS
    # =========================
    logger.addHandler(file_handler)
    logger.addHandler(console_handler)

    return logger