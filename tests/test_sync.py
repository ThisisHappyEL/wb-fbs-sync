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
from app.marking_codes import load_marking_codes
from app.sync_service import SyncService
from app.wb_client import StockUpdateItem, WbClient
from app.web import create_app


def _make_settings(
    tmp_path: Path,
    csv_path: Path,
    marking_path: Path | None = None,
    *,
    confirm_mass_zero: bool = True,
) -> Settings:
    return Settings(
        wb_token="SECRET_TEST_TOKEN_9999",
        content_api_url="https://content-api.test",
        marketplace_api_url="https://marketplace-api.test",
        common_api_url="https://common-api.test",
        warehouse_id=441469,
        warehouse_name="Основной склад",
        warehouse_aliases={
            "Основной": 441469,
            "Основной склад": 441469,
            "Химки": 157123,
            "Склад Химки": 157123,
        },
        csv_path=csv_path,
        marking_codes_path=marking_path or (tmp_path / "missing_codes.txt"),
        marked_articles=("TS-0233", "TS-0469"),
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


def test_parse_csv_three_columns_and_dirty(tmp_path: Path) -> None:
    csv_file = tmp_path / "stocks.csv"
    csv_file.write_text(
        "\n".join(
            [
                "баркод;склад;остаток",
                "111;Основной;",
                "222;Основной;10",
                "222;Химки;5",
                "333;Химки;н/д",
                "444;Основной;-5",
                "555;Основной;12,5",
                "666;Основной;10",
                "666;Основной;10",
                "777;Основной;12",
                "777;Основной;52",
            ]
        ),
        encoding="utf-8",
    )

    res = parse_stocks_csv(csv_file)
    assert res.status == CsvStatus.OK
    assert res.valid_stocks_by_warehouse == {
        "Основной": {"222": 10, "666": 10},
        "Химки": {"222": 5},
    }
    reasons = {i.barcode: i.reason_code for i in res.issues}
    assert reasons == {
        "111": "csv_empty_qty",
        "333": "csv_non_integer",
        "444": "csv_negative_qty",
        "555": "csv_non_integer",
        "777": "csv_duplicate_conflict",
    }


def test_load_marking_codes_preserves_gs(tmp_path: Path) -> None:
    mc_file = tmp_path / "codes.txt"
    mc_file.write_bytes(
        b"010208113968381221K0FzpndzECN9H\x1d93IVsv\r\n010206836288909921pqv7VSNMWrKuP\x1d93K6Zu\r\n"
    )
    entries = load_marking_codes(mc_file)
    assert len(entries) == 2
    assert entries[0].barcode == "2081139683812"
    assert "\x1d" in entries[0].code
    assert entries[0].code == "010208113968381221K0FzpndzECN9H\x1d93IVsv"


def test_parse_csv_missing_and_empty(tmp_path: Path) -> None:
    missing = tmp_path / "no_such.csv"
    assert parse_stocks_csv(missing).status == CsvStatus.MISSING

    empty = tmp_path / "empty.csv"
    empty.write_text("баркод;склад;остаток\n", encoding="utf-8")
    assert parse_stocks_csv(empty).status == CsvStatus.EMPTY


def test_wb_client_retries_429_and_bisects_400(tmp_path: Path) -> None:
    app_logger, http_logger = setup_logging(tmp_path / "logs")
    rate_limit_hits = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode()) if request.content else None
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
        finally:
            await client.close()

    asyncio.run(scenario())
    audit_text = (tmp_path / "logs" / "http_audit.log").read_text(encoding="utf-8")
    assert "SECRET_TEST_TOKEN_9999" not in audit_text
    assert "***9999" in audit_text


def test_round2_multiwarehouse_orders_and_marking(tmp_path: Path) -> None:
    csv_path = tmp_path / "stocks.csv"
    csv_path.write_text(
        "\n".join(
            [
                "баркод;склад;остаток",
                "2081139683812;Основной;10",
                "2033003328022;Основной;5",
                "2081139683812;Химки;4",
            ]
        ),
        encoding="utf-8",
    )
    mc_path = tmp_path / "codes.txt"
    mc_path.write_bytes(b"010208113968381221K0FzpndzECN9H\x1d93IVsv\r\n")

    settings = _make_settings(tmp_path, csv_path, mc_path, confirm_mass_zero=True)
    app_logger, http_logger = setup_logging(settings.log_dir)
    db = Database(settings.db_path)

    wh_stocks = {
        441469: {1: 10, 2: 5},
        157123: {1: 10},
    }
    sgtin_calls: list[tuple[int, list[str]]] = []
    supply_orders: list[tuple[str, int]] = []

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
                            "vendorCode": "TS-0233",
                            "sizes": [{"chrtID": 1, "skus": ["2081139683812"]}],
                        },
                        {
                            "nmID": 2,
                            "vendorCode": "TS-0469",
                            "sizes": [{"chrtID": 2, "skus": ["2033003328022"]}],
                        },
                    ],
                    "cursor": {"total": 2},
                },
            )
        if path == "/api/v3/orders/new":
            return httpx.Response(
                200,
                json={
                    "orders": [
                        {
                            "id": 9001,
                            "warehouseId": 441469,
                            "chrtId": 1,
                            "skus": ["2081139683812"],
                            "article": "TS-0233",
                            "requiredMeta": ["sgtin"],
                            "supplyId": None,
                        },
                        {
                            "id": 9002,
                            "warehouseId": 441469,
                            "chrtId": 2,
                            "skus": ["2033003328022"],
                            "article": "TS-0469",
                            "requiredMeta": ["sgtin"],
                            "supplyId": None,
                        },
                    ]
                },
            )
        if path == "/api/v3/orders" and request.method == "GET":
            return httpx.Response(
                200,
                json={
                    "next": 9003,
                    "orders": [
                        {
                            "id": 9001,
                            "warehouseId": 441469,
                            "chrtId": 1,
                            "skus": ["2081139683812"],
                            "article": "TS-0233",
                            "supplyId": None,
                        },
                        {
                            "id": 9002,
                            "warehouseId": 441469,
                            "chrtId": 2,
                            "skus": ["2033003328022"],
                            "article": "TS-0469",
                            "supplyId": None,
                        },
                        {
                            "id": 9003,
                            "warehouseId": 157123,
                            "chrtId": 1,
                            "skus": ["2081139683812"],
                            "article": "TS-0233",
                            "supplyId": None,
                        },
                        {
                            "id": 9004,
                            "warehouseId": 157123,
                            "chrtId": 1,
                            "skus": ["2081139683812"],
                            "article": "TS-0233",
                            "supplyId": None,
                        },
                    ],
                },
            )
        if path == "/api/v3/orders/status":
            return httpx.Response(
                200,
                json={
                    "orders": [
                        {"id": 9001, "supplierStatus": "new", "wbStatus": "waiting"},
                        {"id": 9002, "supplierStatus": "new", "wbStatus": "waiting"},
                        {"id": 9003, "supplierStatus": "confirm", "wbStatus": "waiting"},
                        {"id": 9004, "supplierStatus": "cancel", "wbStatus": "canceled"},
                    ]
                },
            )
        if path == "/api/v3/supplies" and request.method == "POST":
            return httpx.Response(201, json={"id": "WB-GI-100"})
        if path == "/api/marketplace/v3/supplies/WB-GI-100/orders" and request.method == "PATCH":
            payload = json.loads(request.content.decode())
            for oid in payload["orders"]:
                supply_orders.append(("WB-GI-100", int(oid)))
            return httpx.Response(204)
        if path.endswith("/meta/sgtin") and request.method == "PUT":
            oid = int(path.split("/")[-3])
            payload = json.loads(request.content.decode())
            sgtin_calls.append((oid, payload["sgtins"]))
            return httpx.Response(204)
        if path.startswith("/api/v3/stocks/") and request.method == "POST":
            wh_id = int(path.rsplit("/", 1)[-1])
            return httpx.Response(
                200,
                json={"stocks": [{"chrtId": k, "amount": v} for k, v in wh_stocks[wh_id].items()]},
            )
        if path.startswith("/api/v3/stocks/") and request.method == "PUT":
            wh_id = int(path.rsplit("/", 1)[-1])
            payload = json.loads(request.content.decode())
            for s in payload["stocks"]:
                wh_stocks[wh_id][s["chrtId"]] = s["amount"]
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

    run1_id = asyncio.run(sync_service.run_once(trigger="once"))
    run1 = db.get_latest_run()
    assert run1 is not None and run1["id"] == run1_id
    # На Основном: 10-1=9 и 5-1=4. На Химках: 4-1=3 (9004 отменён, не вычитаем).
    assert wh_stocks[441469] == {1: 9, 2: 4}
    assert wh_stocks[157123] == {1: 3}
    # 9001 получил поставку и sgtin; 9002 без кода попал в ошибки; 9003 тоже без второго кода
    assert supply_orders == [("WB-GI-100", 9001)]
    assert sgtin_calls == [(9001, ["010208113968381221K0FzpndzECN9H\x1d93IVsv"])]
    assert run1["orders_subtracted_count"] == 3
    assert run1["marked_assigned_count"] == 1

    # Проверяем веб-дашборд
    app = create_app(
        db=db,
        sync_service=sync_service,
        poll_interval_seconds=60,
        start_scheduler=False,
    )
    with TestClient(app) as test_client:
        page = test_client.get("/")
        assert page.status_code == 200
        assert "WB-GI-100" in page.text
