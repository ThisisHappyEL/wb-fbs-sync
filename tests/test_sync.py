from __future__ import annotations

import asyncio
import json
from pathlib import Path

import httpx
from fastapi.testclient import TestClient

from app.config import Settings
from app.csv_parser import CsvStatus, parse_stocks_csv
from app.db import Database
from app.logging_setup import setup_logging
from app.sync_service import SyncService
from app.wb_client import StockUpdateItem, WbApiError, WbClient
from app.web import create_app


def _make_settings(tmp_path: Path, csv_path: Path, *, confirm_mass_zero: bool = True) -> Settings:
    return Settings(
        wb_token="SECRET_TEST_TOKEN_9999",
        content_api_url="https://content-api.test",
        marketplace_api_url="https://marketplace-api.test",
        common_api_url="https://common-api.test",
        warehouse_id=441469,
        warehouse_name="Основной склад",
        csv_path=csv_path,
        db_path=tmp_path / "test.db",
        log_dir=tmp_path / "logs",
        poll_interval_seconds=60,
        batch_size=1000,
        request_min_interval_seconds=0.0,
        max_retries=2,
        zero_on_empty_or_missing=True,
        confirm_mass_zero=confirm_mass_zero,
        web_host="127.0.0.1",
        web_port=8000,
    )


def test_parse_csv_dirty_and_duplicates(tmp_path: Path) -> None:
    csv_file = tmp_path / "stocks.csv"
    csv_file.write_text(
        "\n".join(
            [
                "баркод;остаток",
                "111;",
                "222;0",
                "333;н/д",
                "444;-5",
                "555;12,5",
                "666;10",
                "666;10",
                "777;12",
                "777;52",
            ]
        ),
        encoding="utf-8",
    )

    res = parse_stocks_csv(csv_file)
    assert res.status == CsvStatus.OK
    assert res.valid_stocks == {"222": 0, "666": 10}
    reasons = {i.barcode: i.reason_code for i in res.issues}
    assert reasons == {
        "111": "csv_empty_qty",
        "333": "csv_non_integer",
        "444": "csv_negative_qty",
        "555": "csv_non_integer",
        "777": "csv_duplicate_conflict",
    }


def test_parse_csv_missing_and_empty(tmp_path: Path) -> None:
    missing = tmp_path / "no_such.csv"
    assert parse_stocks_csv(missing).status == CsvStatus.MISSING

    empty = tmp_path / "empty.csv"
    empty.write_text("баркод;остаток\n", encoding="utf-8")
    assert parse_stocks_csv(empty).status == CsvStatus.EMPTY


def test_wb_client_retries_429_and_bisects_400(tmp_path: Path) -> None:
    app_logger, http_logger = setup_logging(tmp_path / "logs")
    calls: list[tuple[str, str, dict | None]] = []
    rate_limit_hits = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode()) if request.content else None
        calls.append((request.method, str(request.url), body))
        if request.method == "PUT":
            if rate_limit_hits["count"] == 0:
                rate_limit_hits["count"] += 1
                return httpx.Response(429, headers={"Retry-After": "0.01"}, json={"error": "rate limit"})
            ids = [s["chrtId"] for s in body["stocks"]]
            if 999 in ids:
                return httpx.Response(400, json={"code": "BadChrtId", "message": "chrtId 999 invalid"})
            return httpx.Response(204)
        return httpx.Response(404)

    async def scenario() -> None:
        client = WbClient(
            token="SECRET_TEST_TOKEN_9999",
            content_api_url="https://content-api.test",
            marketplace_api_url="https://marketplace-api.test",
            common_api_url="https://common-api.test",
            request_min_interval_seconds=0.0,
            max_retries=2,
            app_logger=app_logger,
            http_logger=http_logger,
            transport=httpx.MockTransport(handler),
        )
        try:
            items = [
                StockUpdateItem(chrt_id=101, barcode="bc101", amount=5),
                StockUpdateItem(chrt_id=999, barcode="bc999", amount=7),
                StockUpdateItem(chrt_id=102, barcode="bc102", amount=8),
            ]
            res = await client.update_stocks_resilient(441469, items, batch_size=10)
            assert [s.chrt_id for s in res.succeeded] == [101, 102]
            assert len(res.failed) == 1
            assert res.failed[0].item.chrt_id == 999
            assert res.failed[0].status_code == 400
        finally:
            await client.close()

    asyncio.run(scenario())

    audit_text = (tmp_path / "logs" / "http_audit.log").read_text(encoding="utf-8")
    assert "SECRET_TEST_TOKEN_9999" not in audit_text
    assert "***9999" in audit_text


def test_sync_service_diff_and_mass_zero_confirmation(tmp_path: Path) -> None:
    csv_path = tmp_path / "stocks.csv"
    csv_path.write_text(
        "баркод;остаток\nBC1;10\nBC2;20\nUNKNOWN_BC;5\n",
        encoding="utf-8",
    )
    settings = _make_settings(tmp_path, csv_path, confirm_mass_zero=True)
    app_logger, http_logger = setup_logging(settings.log_dir)
    db = Database(settings.db_path)

    wh_stocks = {1: 10, 2: 5}  # 1 уже актуален (10), 2 изменится (5 -> 20)
    put_calls: list[tuple[int, list[dict]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/v3/warehouses":
            return httpx.Response(
                200,
                json=[
                    {"id": 157123, "name": "Склад Химки"},
                    {"id": 441469, "name": "Основной склад"},
                ],
            )
        if path == "/content/v2/get/cards/list":
            return httpx.Response(
                200,
                json={
                    "cards": [
                        {
                            "nmID": 1,
                            "sizes": [
                                {"chrtID": 1, "skus": ["BC1"]},
                                {"chrtID": 2, "skus": ["BC2"]},
                            ],
                        }
                    ],
                    "cursor": {"total": 1},
                },
            )
        if path.startswith("/api/v3/stocks/") and request.method == "POST":
            wh_id = int(path.rsplit("/", 1)[-1])
            assert wh_id == 441469
            return httpx.Response(
                200,
                json={"stocks": [{"chrtId": k, "amount": v} for k, v in wh_stocks.items()]},
            )
        if path.startswith("/api/v3/stocks/") and request.method == "PUT":
            wh_id = int(path.rsplit("/", 1)[-1])
            payload = json.loads(request.content.decode())
            put_calls.append((wh_id, payload["stocks"]))
            for s in payload["stocks"]:
                wh_stocks[s["chrtId"]] = s["amount"]
            return httpx.Response(204)
        return httpx.Response(404)

    wb_client = WbClient(
        token=settings.wb_token,
        content_api_url=settings.content_api_url,
        marketplace_api_url=settings.marketplace_api_url,
        common_api_url=settings.common_api_url,
        request_min_interval_seconds=0.0,
        max_retries=1,
        app_logger=app_logger,
        http_logger=http_logger,
        transport=httpx.MockTransport(handler),
    )
    sync_service = SyncService(settings=settings, db=db, wb_client=wb_client, logger=app_logger)

    # 1. Штатный проход: обновиться должен только BC2 (chrtId=2 -> 20), BC1 уже 10, UNKNOWN_BC в ошибках
    run1_id = asyncio.run(sync_service.run_once(trigger="once"))
    run1 = db.get_latest_run()
    assert run1 is not None and run1["id"] == run1_id
    assert run1["status"] == "partial"
    assert run1["updated_count"] == 1
    assert run1["unchanged_count"] == 1
    assert run1["failed_count"] == 1
    assert put_calls == [(441469, [{"chrtId": 2, "amount": 20}])]

    # 2. Пропал файл -> должен остановиться и ждать подтверждения, не обнуляя склад
    csv_path.unlink()
    run2_id = asyncio.run(sync_service.run_once(trigger="scheduler"))
    run2 = db.get_latest_run()
    assert run2 is not None and run2["id"] == run2_id
    assert run2["status"] == "awaiting_confirmation"
    assert wh_stocks == {1: 10, 2: 20}

    # 3. Проверяем веб-дашборд и подтверждение через API
    app = create_app(
        db=db,
        sync_service=sync_service,
        poll_interval_seconds=60,
        start_scheduler=False,
    )
    with TestClient(app) as test_client:
        page = test_client.get("/")
        assert page.status_code == 200
        assert "Подтвердить обнуление" in page.text

        resp = test_client.post("/api/confirm")
        assert resp.status_code == 200
        data = resp.json()
        assert data["latest_run"]["status"] == "success"
        assert data["latest_run"]["updated_count"] == 2
        assert wh_stocks == {1: 0, 2: 0}
