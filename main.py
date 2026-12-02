from __future__ import annotations

import argparse
import asyncio
import sys

import uvicorn

from app.config import Settings
from app.db import Database
from app.logging_setup import setup_logging
from app.sync_service import SyncService
from app.wb_client import WbClient
from app.web import create_app


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Сервис синхронизации остатков WB FBS")
    parser.add_argument(
        "--once",
        action="store_true",
        help="Выполнить ровно один проход синхронизации и завершиться",
    )
    parser.add_argument(
        "--confirm",
        action="store_true",
        help="Подтвердить массовое обнуление остатков (если файл отсутствует или пуст)",
    )
    return parser.parse_args()


def build_components(settings: Settings) -> tuple[Database, SyncService]:
    app_logger, http_logger = setup_logging(settings.log_dir)
    db = Database(settings.db_path)
    wb_client = WbClient(
        token=settings.wb_token,
        content_api_url=settings.content_api_url,
        marketplace_api_url=settings.marketplace_api_url,
        common_api_url=settings.common_api_url,
        request_min_interval_seconds=settings.request_min_interval_seconds,
        max_retries=settings.max_retries,
        app_logger=app_logger,
        http_logger=http_logger,
    )
    sync_service = SyncService(
        settings=settings,
        db=db,
        wb_client=wb_client,
        logger=app_logger,
    )
    return db, sync_service


async def run_cli_once(settings: Settings, confirm: bool) -> int:
    db, sync_service = build_components(settings)
    try:
        run_id = await sync_service.run_once(
            trigger="once_confirm" if confirm else "once",
            confirm_zero=confirm,
        )
        run = db.get_latest_run()
        if run and run["id"] == run_id:
            print(f"[Run #{run_id}] status={run['status']} | {run['message']}")
            if run["status"] == "awaiting_confirmation":
                print("Для подтверждения обнуления запустите: python main.py --once --confirm")
                return 2
            return 0 if run["status"] in ("success", "partial") else 1
        return 1
    finally:
        await sync_service.wb_client.close()


def main() -> None:
    args = parse_args()
    settings = Settings.from_env()

    if args.once or args.confirm:
        exit_code = asyncio.run(run_cli_once(settings, confirm=args.confirm))
        sys.exit(exit_code)

    db, sync_service = build_components(settings)
    app = create_app(
        db=db,
        sync_service=sync_service,
        poll_interval_seconds=settings.poll_interval_seconds,
        start_scheduler=True,
    )
    uvicorn.run(app, host=settings.web_host, port=settings.web_port, log_level="info")


if __name__ == "__main__":
    main()
