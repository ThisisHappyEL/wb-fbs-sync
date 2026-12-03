from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv


def _parse_bool(value: str | None, default: bool) -> bool:
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "y", "on"}


def _parse_warehouse_aliases(raw: str | None) -> dict[str, int]:
    default = {
        "Основной": 441469,
        "Основной склад": 441469,
        "Химки": 157123,
        "Склад Химки": 157123,
    }
    if not raw or not raw.strip():
        return default
    parsed = json.loads(raw)
    return {str(k).strip(): int(v) for k, v in parsed.items()}


@dataclass(frozen=True)
class Settings:
    wb_token: str
    content_api_url: str
    marketplace_api_url: str
    common_api_url: str
    warehouse_id: int | None
    warehouse_name: str
    warehouse_aliases: dict[str, int]
    csv_path: Path
    marking_codes_path: Path
    marked_articles: tuple[str, ...]
    db_path: Path
    log_dir: Path
    poll_interval_seconds: int
    batch_size: int
    request_min_interval_seconds: float
    max_retries: int
    zero_on_empty_or_missing: bool
    confirm_mass_zero: bool
    web_host: str
    web_port: int

    @classmethod
    def from_env(cls, env_file: Path | None = Path(".env")) -> "Settings":
        if env_file and env_file.exists():
            load_dotenv(env_file, override=False)

        wh_raw = os.getenv("WB_WAREHOUSE_ID", "441469").strip()
        warehouse_id = int(wh_raw) if wh_raw else None
        articles_raw = os.getenv("MARKED_ARTICLES", "TS-0233,TS-0469")
        marked_articles = tuple(a.strip() for a in articles_raw.split(",") if a.strip())

        return cls(
            wb_token=os.getenv("WB_TOKEN", "").strip(),
            content_api_url=os.getenv("WB_CONTENT_API_URL", "https://content-api.wildberries.ru").strip().rstrip("/"),
            marketplace_api_url=os.getenv("WB_MARKETPLACE_API_URL", "https://marketplace-api.wildberries.ru").strip().rstrip("/"),
            common_api_url=os.getenv("WB_COMMON_API_URL", "https://common-api.wildberries.ru").strip().rstrip("/"),
            warehouse_id=warehouse_id,
            warehouse_name=os.getenv("WB_WAREHOUSE_NAME", "Основной склад").strip(),
            warehouse_aliases=_parse_warehouse_aliases(os.getenv("WB_WAREHOUSE_ALIASES")),
            csv_path=Path(os.getenv("CSV_PATH", "../exchange/stocks.csv").strip()),
            marking_codes_path=Path(os.getenv("MARKING_CODES_PATH", "../exchange/коды_маркировки.txt").strip()),
            marked_articles=marked_articles,
            db_path=Path(os.getenv("DB_PATH", "data/stocks_sync.db").strip()),
            log_dir=Path(os.getenv("LOG_DIR", "logs").strip()),
            poll_interval_seconds=max(5, int(os.getenv("POLL_INTERVAL_SECONDS", "60"))),
            batch_size=max(1, min(1000, int(os.getenv("BATCH_SIZE", "1000")))),
            request_min_interval_seconds=max(0.0, float(os.getenv("REQUEST_MIN_INTERVAL_SECONDS", "1.1"))),
            max_retries=max(0, int(os.getenv("MAX_RETRIES", "5"))),
            zero_on_empty_or_missing=_parse_bool(os.getenv("ZERO_ON_EMPTY_OR_MISSING"), True),
            confirm_mass_zero=_parse_bool(os.getenv("CONFIRM_MASS_ZERO"), True),
            web_host=os.getenv("WEB_HOST", "0.0.0.0").strip(),
            web_port=int(os.getenv("WEB_PORT", "8000")),
        )
