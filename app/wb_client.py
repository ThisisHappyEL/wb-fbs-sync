from __future__ import annotations

import asyncio
import logging
import random
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import httpx

from app.logging_setup import log_http_exchange


class WbApiError(Exception):
    def __init__(self, status_code: int, body: str, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.body = body
        self.message = message


@dataclass(frozen=True)
class StockUpdateItem:
    chrt_id: int
    barcode: str
    amount: int


@dataclass(frozen=True)
class FailedStockItem:
    item: StockUpdateItem
    status_code: int
    error_body: str


@dataclass
class StockUpdateResult:
    succeeded: list[StockUpdateItem] = field(default_factory=list)
    failed: list[FailedStockItem] = field(default_factory=list)


class WbClient:
    def __init__(
        self,
        *,
        token: str,
        content_api_url: str,
        marketplace_api_url: str,
        common_api_url: str,
        request_min_interval_seconds: float,
        max_retries: int,
        app_logger: logging.Logger,
        http_logger: logging.Logger,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.token = token
        self.content_api_url = content_api_url.rstrip("/")
        self.marketplace_api_url = marketplace_api_url.rstrip("/")
        self.common_api_url = common_api_url.rstrip("/")
        self.request_min_interval_seconds = request_min_interval_seconds
        self.max_retries = max_retries
        self.app_logger = app_logger
        self.http_logger = http_logger
        self._mp_lock = asyncio.Lock()
        self._last_mp_request_ts = 0.0
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(30.0, connect=10.0),
            transport=transport,
        )

    async def close(self) -> None:
        await self._client.aclose()

    async def _pace_marketplace(self) -> None:
        if self.request_min_interval_seconds <= 0:
            return
        async with self._mp_lock:
            now = time.monotonic()
            elapsed = now - self._last_mp_request_ts
            if elapsed < self.request_min_interval_seconds:
                await asyncio.sleep(self.request_min_interval_seconds - elapsed)
            self._last_mp_request_ts = time.monotonic()

    def _compute_retry_delay(self, attempt: int, headers: httpx.Headers | None) -> float:
        if headers:
            retry_after = headers.get("Retry-After")
            if retry_after:
                try:
                    return max(0.5, float(retry_after))
                except ValueError:
                    pass
            reset_after = headers.get("X-Ratelimit-Reset")
            if reset_after:
                try:
                    val = float(reset_after)
                    if 0 < val <= 120:
                        return val
                except ValueError:
                    pass
        return min(30.0, (1.6 ** attempt) + random.uniform(0.1, 0.5))

    async def _request(
        self,
        method: str,
        url: str,
        *,
        json_body: Any = None,
        pace_marketplace: bool = False,
    ) -> httpx.Response:
        headers = {
            "Authorization": self.token,
            "Content-Type": "application/json",
        }

        last_exc: Exception | None = None
        for attempt in range(self.max_retries + 1):
            if pace_marketplace:
                await self._pace_marketplace()

            ts = datetime.now(timezone.utc).isoformat()
            start = time.monotonic()
            try:
                resp = await self._client.request(
                    method,
                    url,
                    headers=headers,
                    json=json_body,
                )
                duration_ms = (time.monotonic() - start) * 1000
                log_http_exchange(
                    self.http_logger,
                    timestamp=ts,
                    method=method,
                    url=url,
                    request_headers=headers,
                    request_body=json_body,
                    status_code=resp.status_code,
                    response_headers=dict(resp.headers),
                    response_body=resp.text,
                    duration_ms=duration_ms,
                )

                if resp.status_code in (429, 500, 502, 503, 504):
                    if attempt < self.max_retries:
                        delay = self._compute_retry_delay(attempt, resp.headers)
                        self.app_logger.warning(
                            "WB %s %s вернул %s, повтор #%d через %.2fс",
                            method,
                            url,
                            resp.status_code,
                            attempt + 1,
                            delay,
                        )
                        await asyncio.sleep(delay)
                        continue
                    raise WbApiError(
                        resp.status_code,
                        resp.text,
                        f"HTTP {resp.status_code} после {self.max_retries} повторов: {resp.text[:300]}",
                    )

                if resp.status_code >= 400:
                    raise WbApiError(
                        resp.status_code,
                        resp.text,
                        f"HTTP {resp.status_code}: {resp.text[:300]}",
                    )

                return resp

            except (httpx.TransportError, httpx.TimeoutException) as exc:
                duration_ms = (time.monotonic() - start) * 1000
                last_exc = exc
                log_http_exchange(
                    self.http_logger,
                    timestamp=ts,
                    method=method,
                    url=url,
                    request_headers=headers,
                    request_body=json_body,
                    status_code=None,
                    response_headers=None,
                    response_body=None,
                    duration_ms=duration_ms,
                    error=f"{type(exc).__name__}: {exc}",
                )
                if attempt < self.max_retries:
                    delay = self._compute_retry_delay(attempt, None)
                    self.app_logger.warning(
                        "Сетевая ошибка на %s %s (%s), повтор #%d через %.2fс",
                        method,
                        url,
                        exc,
                        attempt + 1,
                        delay,
                    )
                    await asyncio.sleep(delay)
                    continue
                raise WbApiError(0, "", f"Сетевая ошибка: {exc}") from exc

        raise WbApiError(0, "", f"Исчерпаны попытки: {last_exc}")

    async def ping(self) -> dict[str, Any]:
        resp = await self._request("GET", f"{self.common_api_url}/ping")
        return resp.json()

    async def get_warehouses(self) -> list[dict[str, Any]]:
        resp = await self._request(
            "GET",
            f"{self.marketplace_api_url}/api/v3/warehouses",
            pace_marketplace=True,
        )
        return resp.json()

    async def get_all_cards(self) -> list[dict[str, Any]]:
        cards: list[dict[str, Any]] = []
        cursor: dict[str, Any] = {"limit": 100}

        while True:
            resp = await self._request(
                "POST",
                f"{self.content_api_url}/content/v2/get/cards/list",
                json_body={"settings": {"cursor": cursor, "filter": {"withPhoto": -1}}},
            )
            data = resp.json()
            batch = data.get("cards", [])
            cards.extend(batch)
            rc = data.get("cursor", {})
            if rc.get("total", 0) < 100 or not batch:
                break
            cursor = {
                "limit": 100,
                "updatedAt": rc["updatedAt"],
                "nmID": rc["nmID"],
            }
            await asyncio.sleep(0.3)

        return cards

    async def get_stocks(self, warehouse_id: int, chrt_ids: list[int]) -> dict[int, int]:
        stocks_map: dict[int, int] = {}
        unique_ids = list(dict.fromkeys(chrt_ids))
        for i in range(0, len(unique_ids), 1000):
            chunk = unique_ids[i : i + 1000]
            resp = await self._request(
                "POST",
                f"{self.marketplace_api_url}/api/v3/stocks/{warehouse_id}",
                json_body={"chrtIds": chunk},
                pace_marketplace=True,
            )
            for item in resp.json().get("stocks", []):
                cid = int(item["chrtId"])
                stocks_map[cid] = int(item["amount"])
        return stocks_map

    async def put_stocks_chunk(self, warehouse_id: int, items: list[StockUpdateItem]) -> None:
        payload = {
            "stocks": [{"chrtId": item.chrt_id, "amount": item.amount} for item in items]
        }
        await self._request(
            "PUT",
            f"{self.marketplace_api_url}/api/v3/stocks/{warehouse_id}",
            json_body=payload,
            pace_marketplace=True,
        )

    async def update_stocks_resilient(
        self,
        warehouse_id: int,
        items: list[StockUpdateItem],
        *,
        batch_size: int = 1000,
    ) -> StockUpdateResult:
        result = StockUpdateResult()

        async def _send_with_bisect(chunk: list[StockUpdateItem]) -> None:
            if not chunk:
                return
            try:
                await self.put_stocks_chunk(warehouse_id, chunk)
                result.succeeded.extend(chunk)
            except WbApiError as exc:
                if len(chunk) == 1:
                    result.failed.append(
                        FailedStockItem(
                            item=chunk[0],
                            status_code=exc.status_code,
                            error_body=exc.body or exc.message,
                        )
                    )
                    return
                mid = len(chunk) // 2
                self.app_logger.warning(
                    "Батч из %d товаров отклонён (%s), делим пополам (%d + %d)",
                    len(chunk),
                    exc.status_code,
                    mid,
                    len(chunk) - mid,
                )
                await _send_with_bisect(chunk[:mid])
                await _send_with_bisect(chunk[mid:])

        for i in range(0, len(items), batch_size):
            await _send_with_bisect(items[i : i + batch_size])

        return result

    async def get_orders_new(self) -> list[dict[str, Any]]:
        resp = await self._request(
            "GET",
            f"{self.marketplace_api_url}/api/v3/orders/new",
            pace_marketplace=True,
        )
        return resp.json().get("orders", [])

    async def get_all_orders(self) -> list[dict[str, Any]]:
        orders: list[dict[str, Any]] = []
        nxt = 0
        while True:
            resp = await self._request(
                "GET",
                f"{self.marketplace_api_url}/api/v3/orders?limit=1000&next={nxt}",
                pace_marketplace=True,
            )
            data = resp.json()
            batch = data.get("orders", [])
            orders.extend(batch)
            new_nxt = data.get("next")
            if not batch or new_nxt is None or new_nxt == nxt:
                break
            nxt = int(new_nxt)
        return orders

    async def get_orders_status(self, order_ids: list[int]) -> dict[int, dict[str, Any]]:
        statuses: dict[int, dict[str, Any]] = {}
        unique_ids = list(dict.fromkeys(order_ids))
        for i in range(0, len(unique_ids), 1000):
            chunk = unique_ids[i : i + 1000]
            resp = await self._request(
                "POST",
                f"{self.marketplace_api_url}/api/v3/orders/status",
                json_body={"orders": chunk},
                pace_marketplace=True,
            )
            for item in resp.json().get("orders", []):
                statuses[int(item["id"])] = item
        return statuses

    async def create_supply(self, name: str) -> str:
        resp = await self._request(
            "POST",
            f"{self.marketplace_api_url}/api/v3/supplies",
            json_body={"name": name},
            pace_marketplace=True,
        )
        return str(resp.json()["id"])

    async def add_order_to_supply(self, supply_id: str, order_id: int) -> None:
        try:
            await self._request(
                "PATCH",
                f"{self.marketplace_api_url}/api/v3/supplies/{supply_id}/orders/{order_id}",
                pace_marketplace=True,
            )
        except WbApiError as exc:
            if exc.status_code in (404, 405):
                await self._request(
                    "PATCH",
                    f"{self.marketplace_api_url}/api/v3/supplies/{supply_id}/orders",
                    json_body={"orders": [order_id]},
                    pace_marketplace=True,
                )
            else:
                raise

    async def set_order_sgtin(self, order_id: int, sgtin: str) -> None:
        await self._request(
            "PUT",
            f"{self.marketplace_api_url}/api/v3/orders/{order_id}/meta/sgtin",
            json_body={"sgtins": [sgtin]},
            pace_marketplace=True,
        )
