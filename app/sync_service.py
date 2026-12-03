from __future__ import annotations

import asyncio
import logging
from collections import Counter
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from app.config import Settings
from app.csv_parser import CsvStatus, parse_stocks_csv
from app.db import Database, ErrorRecord
from app.marking_codes import load_marking_codes
from app.wb_client import StockUpdateItem, WbApiError, WbClient


@dataclass(frozen=True)
class WarehouseInfo:
    id: int
    name: str


class SyncService:
    PENDING_ZERO_KEY = "pending_zero_confirmation"
    ACTIVE_SUPPLY_KEY = "active_marked_supply_id"

    def __init__(
        self,
        *,
        settings: Settings,
        db: Database,
        wb_client: WbClient,
        logger: logging.Logger,
    ) -> None:
        self.settings = settings
        self.db = db
        self.wb_client = wb_client
        self.logger = logger
        self._lock = asyncio.Lock()

    @staticmethod
    def _now_iso() -> str:
        return datetime.now().astimezone().isoformat(timespec="seconds")

    def _resolve_warehouse_label(
        self,
        label: str,
        warehouses_by_id: dict[int, WarehouseInfo],
        warehouses_by_name: dict[str, WarehouseInfo],
    ) -> WarehouseInfo | None:
        if label == "":
            if self.settings.warehouse_id and self.settings.warehouse_id in warehouses_by_id:
                return warehouses_by_id[self.settings.warehouse_id]
            return warehouses_by_name.get(self.settings.warehouse_name)

        alias_id = self.settings.warehouse_aliases.get(label)
        if alias_id and alias_id in warehouses_by_id:
            return warehouses_by_id[alias_id]

        if label in warehouses_by_name:
            return warehouses_by_name[label]

        matches = [wh for name, wh in warehouses_by_name.items() if label.lower() in name.lower()]
        if len(matches) == 1:
            return matches[0]
        return None

    @staticmethod
    def _build_catalog_index(cards: list[dict[str, Any]]) -> tuple[dict[str, int], dict[int, list[str]]]:
        sku_to_chrt: dict[str, int] = {}
        chrt_to_skus: dict[int, list[str]] = {}
        for card in cards:
            for size in card.get("sizes", []):
                chrt_raw = size.get("chrtID")
                if chrt_raw is None:
                    continue
                chrt_id = int(chrt_raw)
                skus_list = chrt_to_skus.setdefault(chrt_id, [])
                for sku in size.get("skus", []):
                    sku_str = str(sku).strip()
                    if not sku_str:
                        continue
                    sku_to_chrt[sku_str] = chrt_id
                    if sku_str not in skus_list:
                        skus_list.append(sku_str)
        return sku_to_chrt, chrt_to_skus

    async def _fetch_orders_snapshot(self) -> tuple[list[dict[str, Any]], dict[int, dict[str, Any]]]:
        new_orders = await self.wb_client.get_orders_new()
        all_orders = await self.wb_client.get_all_orders()

        orders_by_id: dict[int, dict[str, Any]] = {}
        for o in all_orders:
            orders_by_id[int(o["id"])] = dict(o)
        # /orders/new содержит requiredMeta и свежие поля
        for o in new_orders:
            oid = int(o["id"])
            merged = orders_by_id.get(oid, {})
            merged.update(o)
            orders_by_id[oid] = merged

        order_ids = list(orders_by_id.keys())
        statuses = await self.wb_client.get_orders_status(order_ids) if order_ids else {}
        return list(orders_by_id.values()), statuses

    def _is_order_active(self, order: dict[str, Any], statuses: dict[int, dict[str, Any]]) -> bool:
        oid = int(order["id"])
        st = statuses.get(oid, {})
        sup_status = st.get("supplierStatus")
        wb_status = st.get("wbStatus")
        if sup_status in ("complete", "cancel") or wb_status in ("canceled", "sorted"):
            return False
        if sup_status in ("new", "confirm"):
            return True
        # Если статус не пришёл, но заказ был в /orders/new -> активен
        return "requiredMeta" in order

    def _is_order_marked(self, order: dict[str, Any]) -> bool:
        req_meta = order.get("requiredMeta") or []
        if "sgtin" in req_meta:
            return True
        article = str(order.get("article", "")).strip()
        return article in self.settings.marked_articles

    async def _ensure_supply(self) -> str:
        supply_id = self.db.get_state(self.ACTIVE_SUPPLY_KEY)
        if supply_id:
            return str(supply_id)
        name = f"FBS-Marked-{datetime.now().strftime('%Y%m%d-%H%M')}"
        supply_id = await self.wb_client.create_supply(name)
        self.db.set_state(self.ACTIVE_SUPPLY_KEY, supply_id)
        self.logger.info("Создана поставка для маркированных товаров: %s (%s)", supply_id, name)
        return supply_id

    async def _process_marked_orders(
        self,
        orders: list[dict[str, Any]],
        statuses: dict[int, dict[str, Any]],
        errors: list[ErrorRecord],
    ) -> tuple[int, str | None]:
        assigned_count = 0
        supply_id: str | None = self.db.get_state(self.ACTIVE_SUPPLY_KEY)

        marked_candidates = [
            o for o in orders
            if self._is_order_active(o, statuses) and self._is_order_marked(o)
        ]
        marked_candidates.sort(key=lambda o: int(o["id"]))

        for order in marked_candidates:
            oid = int(order["id"])
            wh_id = int(order["warehouseId"])
            skus = order.get("skus") or []
            barcode = str(skus[0]).strip() if skus else ""
            article = str(order.get("article", "")).strip()

            existing = self.db.get_marked_order(oid)
            if existing and existing["status"] == "assigned":
                continue

            # Если код уже привязывали к этому заказу (например, после частичного сбоя), используем его повторно
            code = existing["sgtin_code"] if (existing and existing.get("sgtin_code")) else None
            if not code:
                code = self.db.get_available_marking_code(barcode)

            if not code:
                msg = f"Задание #{oid} ({article}, склад {wh_id}): отсутствует свободный код маркировки для баркода {barcode}"
                self.db.upsert_marked_order(
                    order_id=oid,
                    warehouse_id=wh_id,
                    barcode=barcode,
                    article=article,
                    supply_id=order.get("supplyId"),
                    sgtin_code=None,
                    status="missing_code",
                    message=msg,
                    updated_at=self._now_iso(),
                )
                errors.append(
                    ErrorRecord(
                        stage="marking",
                        barcode=barcode,
                        chrt_id=int(order["chrtId"]) if order.get("chrtId") else None,
                        raw_value=str(oid),
                        reason_code="missing_marking_code",
                        message=msg,
                    )
                )
                continue

            try:
                in_supply = existing["supply_id"] if (existing and existing.get("supply_id")) else order.get("supplyId")
                if not in_supply:
                    supply_id = await self._ensure_supply()
                    try:
                        await self.wb_client.add_order_to_supply(supply_id, oid)
                        in_supply = supply_id
                    except WbApiError as exc:
                        # На случай если стенд требует сначала sgtin, а потом добавление в поставку
                        if exc.status_code in (400, 409):
                            await self.wb_client.set_order_sgtin(oid, code)
                            await self.wb_client.add_order_to_supply(supply_id, oid)
                            in_supply = supply_id
                        else:
                            raise

                # Закрепляем sgtin (идемпотентно или при первой привязке)
                if not (existing and existing.get("status") == "sgtin_only_done"):
                    await self.wb_client.set_order_sgtin(oid, code)

                self.db.mark_code_used(code, oid, self._now_iso())
                self.db.upsert_marked_order(
                    order_id=oid,
                    warehouse_id=wh_id,
                    barcode=barcode,
                    article=article,
                    supply_id=str(in_supply),
                    sgtin_code=code,
                    status="assigned",
                    message=f"Добавлено в поставку {in_supply}, код закреплён",
                    updated_at=self._now_iso(),
                )
                assigned_count += 1
                self.logger.info(
                    "Маркированный заказ #%d (%s, баркод %s) добавлен в поставку %s с кодом",
                    oid,
                    article,
                    barcode,
                    in_supply,
                )
            except WbApiError as exc:
                msg = f"Задание #{oid} ({article}): ошибка WB API при обработке маркировки: {exc.message}"
                self.db.upsert_marked_order(
                    order_id=oid,
                    warehouse_id=wh_id,
                    barcode=barcode,
                    article=article,
                    supply_id=str(in_supply) if in_supply else None,
                    sgtin_code=None,
                    status="error",
                    message=msg,
                    updated_at=self._now_iso(),
                )
                errors.append(
                    ErrorRecord(
                        stage="marking",
                        barcode=barcode,
                        chrt_id=int(order["chrtId"]) if order.get("chrtId") else None,
                        raw_value=str(oid),
                        reason_code=f"marking_http_{exc.status_code}",
                        message=msg,
                    )
                )

        return assigned_count, supply_id

    async def run_once(self, *, trigger: str = "manual", confirm_zero: bool = False) -> int:
        async with self._lock:
            started_at = self._now_iso()
            run_id = self.db.create_run(started_at=started_at, trigger=trigger)
            self.logger.info("Старт прохода #%d (trigger=%s)", run_id, trigger)

            errors: list[ErrorRecord] = []
            csv_status_str = "unknown"
            total_csv_rows = 0
            valid_csv_items = 0
            matched_wb_items = 0
            updated_count = 0
            unchanged_count = 0
            orders_subtracted_count = 0
            marked_assigned_count = 0
            per_wh_summary: list[dict[str, Any]] = []
            primary_wh_id: int | None = self.settings.warehouse_id
            primary_wh_name: str = self.settings.warehouse_name

            try:
                if not self.settings.wb_token:
                    raise RuntimeError("Не задан WB_TOKEN в настройках")

                # 1. Подгружаем коды маркировки в SQLite (не затирая уже использованные)
                mc_entries = load_marking_codes(self.settings.marking_codes_path)
                self.db.upsert_marking_codes([(e.code, e.gtin, e.barcode) for e in mc_entries])

                # 2. Склады WB
                raw_warehouses = await self.wb_client.get_warehouses()
                warehouses_by_id = {
                    int(w["id"]): WarehouseInfo(id=int(w["id"]), name=str(w.get("name", "")))
                    for w in raw_warehouses
                }
                warehouses_by_name = {wh.name: wh for wh in warehouses_by_id.values()}

                # 3. Парсим CSV
                csv_result = parse_stocks_csv(self.settings.csv_path)
                csv_status_str = csv_result.status.value
                total_csv_rows = csv_result.total_rows
                valid_csv_items = csv_result.total_valid_items

                for w in csv_result.warnings:
                    self.logger.info("CSV предупреждение: %s", w)

                for issue in csv_result.issues:
                    wh_prefix = f"[{issue.warehouse}] " if issue.warehouse else ""
                    errors.append(
                        ErrorRecord(
                            stage="csv",
                            barcode=issue.barcode,
                            chrt_id=None,
                            raw_value=issue.raw_value,
                            reason_code=issue.reason_code,
                            message=(
                                f"{wh_prefix}Стр. {issue.line_number}: {issue.message}"
                                if issue.line_number
                                else f"{wh_prefix}{issue.message}"
                            ),
                        )
                    )

                # 4. Карточки WB и заказы
                cards = await self.wb_client.get_all_cards()
                sku_to_chrt, chrt_to_skus = self._build_catalog_index(cards)
                all_chrt_ids = list(chrt_to_skus.keys())

                orders, order_statuses = await self._fetch_orders_snapshot()

                # Ветка 1: файла нет или он пуст -> обнуляем все известные склады (с предохранителем)
                if csv_result.status in (CsvStatus.MISSING, CsvStatus.EMPTY):
                    reason_text = (
                        f"Файл {self.settings.csv_path} отсутствует"
                        if csv_result.status == CsvStatus.MISSING
                        else f"Файл {self.settings.csv_path} пуст"
                    )
                    if not self.settings.zero_on_empty_or_missing:
                        msg = f"{reason_text}. Обнуление отключено настройкой ZERO_ON_EMPTY_OR_MISSING=false."
                        self.db.finish_run(
                            run_id,
                            finished_at=self._now_iso(),
                            status="failed",
                            warehouse_id=primary_wh_id,
                            warehouse_name=primary_wh_name,
                            csv_status=csv_status_str,
                            total_csv_rows=0,
                            valid_csv_items=0,
                            matched_wb_items=0,
                            updated_count=0,
                            unchanged_count=0,
                            failed_count=len(errors),
                            message=msg,
                            errors=errors,
                        )
                        return run_id

                    target_warehouses = list(warehouses_by_id.values())
                    pending_by_wh: list[tuple[WarehouseInfo, list[StockUpdateItem], int]] = []
                    total_to_zero = 0

                    for wh in target_warehouses:
                        cur = await self.wb_client.get_stocks(wh.id, all_chrt_ids)
                        to_zero = [
                            StockUpdateItem(
                                chrt_id=cid,
                                barcode=chrt_to_skus[cid][0] if chrt_to_skus.get(cid) else str(cid),
                                amount=0,
                            )
                            for cid in all_chrt_ids
                            if cur.get(cid, 0) > 0
                        ]
                        unch = len(all_chrt_ids) - len(to_zero)
                        unchanged_count += unch
                        matched_wb_items += len(all_chrt_ids)
                        total_to_zero += len(to_zero)
                        pending_by_wh.append((wh, to_zero, unch))

                    if total_to_zero > 0 and self.settings.confirm_mass_zero and not confirm_zero:
                        pending_payload = {
                            "run_id": run_id,
                            "reason": reason_text,
                            "warehouse_id": None,
                            "warehouse_name": ", ".join(wh.name for wh in target_warehouses),
                            "items_to_zero": total_to_zero,
                            "requested_at": self._now_iso(),
                        }
                        self.db.set_state(self.PENDING_ZERO_KEY, pending_payload)
                        msg = f"{reason_text}. Требуется подтверждение обнуления {total_to_zero} позиций."
                        self.db.finish_run(
                            run_id,
                            finished_at=self._now_iso(),
                            status="awaiting_confirmation",
                            warehouse_id=primary_wh_id,
                            warehouse_name=pending_payload["warehouse_name"],
                            csv_status=csv_status_str,
                            total_csv_rows=0,
                            valid_csv_items=0,
                            matched_wb_items=matched_wb_items,
                            updated_count=0,
                            unchanged_count=unchanged_count,
                            failed_count=0,
                            message=msg,
                            errors=errors,
                        )
                        return run_id

                    for wh, to_zero, unch in pending_by_wh:
                        wh_upd = 0
                        if to_zero:
                            upd_res = await self.wb_client.update_stocks_resilient(
                                wh.id, to_zero, batch_size=self.settings.batch_size
                            )
                            wh_upd = len(upd_res.succeeded)
                            updated_count += wh_upd
                            for f in upd_res.failed:
                                errors.append(
                                    ErrorRecord(
                                        stage="wb_api",
                                        barcode=f.item.barcode,
                                        chrt_id=f.item.chrt_id,
                                        raw_value="0",
                                        reason_code=f"wb_http_{f.status_code}",
                                        message=f"[{wh.name}] {f.error_body}",
                                    )
                                )
                        per_wh_summary.append(
                            {"id": wh.id, "name": wh.name, "updated": wh_upd, "unchanged": unch, "orders_subtracted": 0}
                        )

                    self.db.delete_state(self.PENDING_ZERO_KEY)
                    status = "partial" if errors else "success"
                    msg = f"{reason_text}. Обнулено позиций: {updated_count}, уже 0: {unchanged_count}."
                    self.db.finish_run(
                        run_id,
                        finished_at=self._now_iso(),
                        status=status,
                        warehouse_id=primary_wh_id,
                        warehouse_name=", ".join(w.name for w in target_warehouses),
                        csv_status=csv_status_str,
                        total_csv_rows=0,
                        valid_csv_items=0,
                        matched_wb_items=matched_wb_items,
                        updated_count=updated_count,
                        unchanged_count=unchanged_count,
                        failed_count=len(errors),
                        message=msg,
                        errors=errors,
                        details={"warehouses": per_wh_summary},
                    )
                    return run_id

                # Ветка 2: нормальный CSV
                self.db.delete_state(self.PENDING_ZERO_KEY)

                # Подсчёт активных заказов по (warehouse_id, chrt_id)
                active_orders_counter: Counter[tuple[int, int]] = Counter()
                for order in orders:
                    if not self._is_order_active(order, order_statuses):
                        continue
                    wh_id = order.get("warehouseId")
                    chrt_id = order.get("chrtId")
                    if wh_id is not None and chrt_id is not None:
                        active_orders_counter[(int(wh_id), int(chrt_id))] += 1

                resolved_wh_names: list[str] = []

                for wh_label, barcode_qty_map in csv_result.valid_stocks_by_warehouse.items():
                    wh_info = self._resolve_warehouse_label(
                        wh_label, warehouses_by_id, warehouses_by_name
                    )
                    if not wh_info:
                        errors.append(
                            ErrorRecord(
                                stage="csv",
                                barcode="",
                                chrt_id=None,
                                raw_value=wh_label,
                                reason_code="unknown_warehouse",
                                message=f"Склад '{wh_label}' из CSV не найден в WB API",
                            )
                        )
                        continue

                    resolved_wh_names.append(f"{wh_info.name} ({wh_info.id})")
                    by_chrt: dict[int, list[tuple[str, int]]] = {}
                    for barcode, qty in barcode_qty_map.items():
                        chrt_id = sku_to_chrt.get(barcode)
                        if chrt_id is None:
                            errors.append(
                                ErrorRecord(
                                    stage="catalog",
                                    barcode=barcode,
                                    chrt_id=None,
                                    raw_value=str(qty),
                                    reason_code="not_found_in_wb",
                                    message=f"[{wh_info.name}] Баркод отсутствует в карточках товаров WB",
                                )
                            )
                            continue
                        by_chrt.setdefault(chrt_id, []).append((barcode, qty))

                    desired_items: list[StockUpdateItem] = []
                    wh_orders_subtracted = 0

                    for chrt_id, entries in by_chrt.items():
                        distinct_qtys = {qty for _, qty in entries}
                        if len(distinct_qtys) > 1:
                            details = ", ".join(f"{bc}={q}" for bc, q in entries)
                            for bc, q in entries:
                                errors.append(
                                    ErrorRecord(
                                        stage="csv",
                                        barcode=bc,
                                        chrt_id=chrt_id,
                                        raw_value=str(q),
                                        reason_code="chrt_id_conflict",
                                        message=f"[{wh_info.name}] Разные остатки для одного chrtID={chrt_id} ({details})",
                                    )
                                )
                            continue
                        rep_barcode, raw_qty = entries[0]
                        reserved = active_orders_counter.get((wh_info.id, chrt_id), 0)
                        if reserved > 0:
                            wh_orders_subtracted += reserved
                        final_qty = max(0, raw_qty - reserved)
                        desired_items.append(
                            StockUpdateItem(chrt_id=chrt_id, barcode=rep_barcode, amount=final_qty)
                        )

                    orders_subtracted_count += wh_orders_subtracted
                    matched_wb_items += len(desired_items)

                    current_stocks = await self.wb_client.get_stocks(
                        wh_info.id,
                        [item.chrt_id for item in desired_items],
                    )
                    to_update = [
                        item
                        for item in desired_items
                        if current_stocks.get(item.chrt_id) != item.amount
                    ]
                    wh_unchanged = len(desired_items) - len(to_update)
                    unchanged_count += wh_unchanged

                    wh_updated = 0
                    if to_update:
                        upd_res = await self.wb_client.update_stocks_resilient(
                            wh_info.id,
                            to_update,
                            batch_size=self.settings.batch_size,
                        )
                        wh_updated = len(upd_res.succeeded)
                        updated_count += wh_updated
                        for f in upd_res.failed:
                            errors.append(
                                ErrorRecord(
                                    stage="wb_api",
                                    barcode=f.item.barcode,
                                    chrt_id=f.item.chrt_id,
                                    raw_value=str(f.item.amount),
                                    reason_code=f"wb_http_{f.status_code}",
                                    message=f"[{wh_info.name}] {f.error_body}",
                                )
                            )

                    per_wh_summary.append(
                        {
                            "id": wh_info.id,
                            "name": wh_info.name,
                            "updated": wh_updated,
                            "unchanged": wh_unchanged,
                            "orders_subtracted": wh_orders_subtracted,
                        }
                    )

                # 5. Маркированные задания: поставка + коды Честного Знака
                marked_assigned_count, supply_id = await self._process_marked_orders(
                    orders, order_statuses, errors
                )

                wh_display = ", ".join(resolved_wh_names) if resolved_wh_names else primary_wh_name
                failed_count = len(errors)
                status = "partial" if failed_count > 0 else "success"
                wh_parts = "; ".join(
                    f"{w['name']}: +{w['updated']} / ={w['unchanged']} (вычтено заказов: {w['orders_subtracted']})"
                    for w in per_wh_summary
                )
                msg = (
                    f"{wh_parts}. Маркировка: привязано {marked_assigned_count}"
                    + (f" (поставка {supply_id})" if supply_id else "")
                    + f". Проблемных/пропущенных: {failed_count}."
                )
                self.logger.info("Проход #%d завершён: %s", run_id, msg)

                self.db.finish_run(
                    run_id,
                    finished_at=self._now_iso(),
                    status=status,
                    warehouse_id=per_wh_summary[0]["id"] if len(per_wh_summary) == 1 else None,
                    warehouse_name=wh_display,
                    csv_status=csv_status_str,
                    total_csv_rows=total_csv_rows,
                    valid_csv_items=valid_csv_items,
                    matched_wb_items=matched_wb_items,
                    updated_count=updated_count,
                    unchanged_count=unchanged_count,
                    failed_count=failed_count,
                    orders_subtracted_count=orders_subtracted_count,
                    marked_assigned_count=marked_assigned_count,
                    details={
                        "warehouses": per_wh_summary,
                        "supply_id": supply_id,
                        "active_orders_total": sum(active_orders_counter.values()),
                    },
                    message=msg,
                    errors=errors,
                )
                return run_id

            except Exception as exc:
                self.logger.exception("Ошибка прохода #%d: %s", run_id, exc)
                errors.append(
                    ErrorRecord(
                        stage="wb_api" if isinstance(exc, WbApiError) else "system",
                        barcode="",
                        chrt_id=None,
                        raw_value="",
                        reason_code="run_exception",
                        message=str(exc),
                    )
                )
                self.db.finish_run(
                    run_id,
                    finished_at=self._now_iso(),
                    status="failed",
                    warehouse_id=primary_wh_id,
                    warehouse_name=primary_wh_name,
                    csv_status=csv_status_str,
                    total_csv_rows=total_csv_rows,
                    valid_csv_items=valid_csv_items,
                    matched_wb_items=matched_wb_items,
                    updated_count=updated_count,
                    unchanged_count=unchanged_count,
                    failed_count=len(errors),
                    orders_subtracted_count=orders_subtracted_count,
                    marked_assigned_count=marked_assigned_count,
                    message=f"Сбой прохода: {exc}",
                    errors=errors,
                )
                return run_id
