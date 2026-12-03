from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, AsyncIterator

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.templating import Jinja2Templates

from app.db import Database
from app.sync_service import SyncService

TEMPLATES_DIR = Path(__file__).resolve().parent / "templates"


def create_app(
    *,
    db: Database,
    sync_service: SyncService,
    poll_interval_seconds: int,
    start_scheduler: bool = True,
) -> FastAPI:
    templates = Jinja2Templates(directory=str(TEMPLATES_DIR))

    async def _scheduler_loop() -> None:
        while True:
            try:
                await sync_service.run_once(trigger="scheduler")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                sync_service.logger.exception("Неожиданная ошибка планировщика: %s", exc)
            await asyncio.sleep(poll_interval_seconds)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        scheduler_task: asyncio.Task[None] | None = None
        if start_scheduler:
            scheduler_task = asyncio.create_task(_scheduler_loop())
        try:
            yield
        finally:
            if scheduler_task:
                scheduler_task.cancel()
                try:
                    await scheduler_task
                except asyncio.CancelledError:
                    pass
            await sync_service.wb_client.close()

    app = FastAPI(title="WB Stocks Sync", lifespan=lifespan)

    def _build_dashboard_payload() -> dict[str, Any]:
        latest_run = db.get_latest_run()
        details: dict[str, Any] = {}
        if latest_run and latest_run.get("details_json"):
            try:
                details = json.loads(latest_run["details_json"])
            except ValueError:
                details = {}
        errors = db.get_run_errors(latest_run["id"]) if latest_run else []
        recent_runs = db.get_recent_runs(limit=15)
        pending_zero = db.get_state(SyncService.PENDING_ZERO_KEY)
        marked_orders = db.get_all_marked_orders()
        marking_codes = db.get_marking_codes_summary()
        active_supply_id = db.get_state(SyncService.ACTIVE_SUPPLY_KEY)
        return {
            "latest_run": latest_run,
            "details": details,
            "errors": errors,
            "recent_runs": recent_runs,
            "pending_zero": pending_zero,
            "marked_orders": marked_orders,
            "marking_codes": marking_codes,
            "active_supply_id": active_supply_id,
            "poll_interval_seconds": poll_interval_seconds,
        }

    @app.get("/", response_class=HTMLResponse)
    async def index(request: Request) -> HTMLResponse:
        payload = _build_dashboard_payload()
        return templates.TemplateResponse(
            request=request,
            name="index.html",
            context=payload,
        )

    @app.get("/api/status")
    async def api_status() -> JSONResponse:
        return JSONResponse(_build_dashboard_payload())

    @app.post("/api/sync-now")
    async def api_sync_now() -> JSONResponse:
        run_id = await sync_service.run_once(trigger="manual")
        return JSONResponse({"ok": True, "run_id": run_id, **_build_dashboard_payload()})

    @app.post("/api/confirm")
    async def api_confirm_zero() -> JSONResponse:
        run_id = await sync_service.run_once(trigger="confirm", confirm_zero=True)
        return JSONResponse({"ok": True, "run_id": run_id, **_build_dashboard_payload()})

    return app
