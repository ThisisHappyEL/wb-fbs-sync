from __future__ import annotations

import json
import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any


def mask_headers(headers: dict[str, Any] | None) -> dict[str, Any]:
    if not headers:
        return {}
    masked: dict[str, Any] = {}
    for k, v in headers.items():
        if k.lower() in {"authorization", "x-api-key", "cookie", "set-cookie"}:
            val_str = str(v)
            if len(val_str) > 8:
                masked[k] = f"***{val_str[-4:]}"
            else:
                masked[k] = "***MASKED***"
        else:
            masked[k] = v
    return masked


def setup_logging(log_dir: Path) -> tuple[logging.Logger, logging.Logger]:
    log_dir.mkdir(parents=True, exist_ok=True)

    formatter = logging.Formatter(
        fmt="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    app_logger = logging.getLogger("wb_sync")
    app_logger.setLevel(logging.INFO)
    app_logger.handlers.clear()
    app_logger.propagate = False

    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(formatter)
    app_logger.addHandler(stream_handler)

    file_handler = RotatingFileHandler(
        log_dir / "service.log",
        maxBytes=2 * 1024 * 1024,
        backupCount=3,
        encoding="utf-8",
    )
    file_handler.setFormatter(formatter)
    app_logger.addHandler(file_handler)

    http_logger = logging.getLogger("wb_sync.http")
    http_logger.setLevel(logging.INFO)
    http_logger.handlers.clear()
    http_logger.propagate = False

    http_handler = RotatingFileHandler(
        log_dir / "http_audit.log",
        maxBytes=3 * 1024 * 1024,
        backupCount=3,
        encoding="utf-8",
    )
    http_handler.setFormatter(logging.Formatter("%(message)s"))
    http_logger.addHandler(http_handler)

    return app_logger, http_logger


def log_http_exchange(
    http_logger: logging.Logger,
    *,
    timestamp: str,
    method: str,
    url: str,
    request_headers: dict[str, Any],
    request_body: Any,
    status_code: int | None,
    response_headers: dict[str, Any] | None,
    response_body: str | None,
    duration_ms: float,
    error: str | None = None,
) -> None:
    record = {
        "ts": timestamp,
        "method": method,
        "url": url,
        "request": {
            "headers": mask_headers(request_headers),
            "body": request_body,
        },
        "response": {
            "status": status_code,
            "headers": mask_headers(response_headers),
            "body": response_body,
        },
        "duration_ms": round(duration_ms, 2),
        "error": error,
    }
    http_logger.info(json.dumps(record, ensure_ascii=False))
