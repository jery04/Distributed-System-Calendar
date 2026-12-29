"""Logging helpers with the project log format."""

import logging  # Imports logging for implementation support
from datetime import datetime, timezone  # Imports datetime, timezone from datetime for implementation support
from typing import Optional  # Imports Optional from typing for implementation support

_CONFIGURED = False


class UTCFormatter(logging.Formatter):
    """Formats log timestamps in UTC using the project date format."""
    # 0. Define a supporting implementation
    def formatTime(
        self, record: logging.LogRecord, datefmt: Optional[str] = None
    ) -> str:
        """Format a log record timestamp in UTC."""
        # 0. Update or initialize state
        timestamp = datetime.fromtimestamp(record.created, timezone.utc)
        # 1. Apply conditional handling
        if datefmt:
            return timestamp.strftime(datefmt)
        # 2. Return the prepared result
        return timestamp.isoformat()


def _formatter() -> logging.Formatter:
    """Create the UTC formatter used by service loggers."""
    # 0. Return the prepared result
    return UTCFormatter(
        "%(asctime)s %(levelname)s %(name)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S%z",
    )


def get_logger(component: str, level: Optional[int] = None) -> logging.Logger:
    """Return a logger that emits the project log format."""
    # 0. Process the next implementation step
    global _CONFIGURED
    # 1. Update or initialize state
    logger = logging.getLogger(f"sdcal.{component}")
    # 2. Apply conditional handling
    if not _CONFIGURED:
        handler = logging.StreamHandler()
        handler.setFormatter(_formatter())
        root = logging.getLogger("sdcal")
        if not root.handlers:
            root.addHandler(handler)
            root.setLevel(logging.INFO)
        _CONFIGURED = True
    # 3. Apply conditional handling
    if level is not None:
        logger.setLevel(level)
    # 4. Return the prepared result
    return logger
