"""Logging: readable lines on a terminal by default, JSON lines with LOG_FORMAT=json."""
from __future__ import annotations

import logging

import structlog


def configure_logging(fmt: str = "console") -> None:
    if fmt == "json":
        processors = [structlog.processors.add_log_level,
                      structlog.processors.TimeStamper(fmt="iso", utc=True),
                      structlog.processors.JSONRenderer()]
    else:
        processors = [structlog.processors.add_log_level,
                      structlog.processors.TimeStamper(fmt="%H:%M:%S", utc=True),
                      structlog.dev.ConsoleRenderer(colors=False)]
    structlog.configure(
        processors=processors,
        wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
        logger_factory=structlog.PrintLoggerFactory(),  # stdout, flushed per line (shows up live in `docker compose logs`)
        cache_logger_on_first_use=False,
    )


def get_logger(name: str = "pipeline"):
    return structlog.get_logger(name)
