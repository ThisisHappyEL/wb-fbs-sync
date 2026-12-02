from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from app.config import Settings
from app.csv_parser import CsvStatus, parse_stocks_csv
from app.db import Database, ErrorRecord
from app.wb_client import StockUpdateItem, WbApiError, WbClient


@dataclass(frozen=True)
class WarehouseInfo:
    id: int
    name: str


class SyncService:
    PENDING_ZERO_KEY = "pending_zero_confirmation"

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

    async def _resolve_warehouse(self) -> WarehouseInfo:
        warehouses = await self.wb_client.get_warehouses()
        if self.settings.warehouse_id is not None:
            for wh in warehouses:
                if int(wh["id"]) == self.settings.warehouse_id:
                    return WarehouseInfo(id=int(wh["id"]), name=str(wh.get("name", "")))
            raise RuntimeError(
                f"Склад WB_WAREHOUSE_ID={self.settings.warehouse_id} не найден в списке складов WB: {warehouses}"
            )

        matches = [
            wh for wh in warehouses if str(wh.get("name", "")).strip() == self.settings.warehouse_name
        ]
        if len(matches) == 1:
            return WarehouseInfo(id=int(matches[0]["id"]), name=str(matches[0]["name"]))
        raise RuntimeError(
            f"Не удалось однозначно определить склад по имени '{self.settings.warehouse_name}': {warehouses}"
        )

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

    async def run_once(self, *, trigger: str = "manual", confirm_zero: bool = False) -> int:
        async with self._lock:
            started_at = self._now_iso()
            run_id = self.db.create_run(started_at=started_at, trigger=trigger)
            self.logger.info("Старт прохода #%d (trigger=%s)", run_id, trigger)

            errors: list[ErrorRecord] = []
            wh_info: WarehouseInfo | None = None
            csv_status_str = "unknown"
            total_csv_rows = 0
            valid_csv_items = 0
            matched_wb_items = 0
            updated_count = 0
            unchanged_count = 0
            failed_count = 0

            try:
                if not self.settings.wb_token:
                    raise RuntimeError("Не задан WB_TOKEN в настройках")

                wh_info = await self._resolve_warehouse()
                csv_result = parse_stocks_csv(self.settings.csv_path)
                csv_status_str = csv_result.status.value
                total_csv_rows = csv_result.total_rows
                valid_csv_items = len(csv_result.valid_stocks)

                for w in csv_result.warnings:
                    self.logger.info("CSV предупреждение: %s", w)

                for issue in csv_result.issues:
                    errors.append(
                        ErrorRecord(
                            stage="csv",
                            barcode=issue.barcode,
                            chrt_id=None,
                            raw_value=issue.raw_value,
                            reason_code=issue.reason_code,
                            message=(
                                f"Стр. {issue.line_number}: {issue.message}"
                                if issue.line_number
                                else issue.message
                            ),
                        )
                    )

                cards = await self.wb_client.get_all_cards()
                sku_to_chrt, chrt_to_skus = self._build_catalog_index(cards)
                all_chrt_ids = list(chrt_to_skus.keys())

                # Ветка 1: файла нет или он пустой -> обнуление всех товаров (с предохранителем)
                if csv_result.status in (CsvStatus.MISSING, CsvStatus.EMPTY):
                    reason_text = (
                        f"Файл {self.settings.csv_path} отсутствует"
                        if csv_result.status == CsvStatus.MISSING
                        else f"Файл {self.settings.csv_path} пуст"
                    )
                    if not self.settings.zero_on_empty_or_missing:
                        msg = f"{reason_text}. Обнуление отключено настройкой ZERO_ON_EMPTY_OR_MISSING=false."
                        self.logger.warning(msg)
                        self.db.finish_run(
                            run_id,
                            finished_at=self._now_iso(),
                            status="failed",
                            warehouse_id=wh_info.id,
                            warehouse_name=wh_info.name,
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

                    current_stocks = await self.wb_client.get_stocks(wh_info.id, all_chrt_ids)
                    to_zero = [
                        StockUpdateItem(
                            chrt_id=cid,
                            barcode=chrt_to_skus[cid][0] if chrt_to_skus.get(cid) else str(cid),
                            amount=0,
                        )
                        for cid in all_chrt_ids
                        if current_stocks.get(cid, 0) > 0
                    ]
                    unchanged_count = len(all_chrt_ids) - len(to_zero)
                    matched_wb_items = len(all_chrt_ids)

                    if to_zero and self.settings.confirm_mass_zero and not confirm_zero:
                        pending_payload = {
                            "run_id": run_id,
                            "reason": reason_text,
                            "warehouse_id": wh_info.id,
                            "warehouse_name": wh_info.name,
                            "items_to_zero": len(to_zero),
                            "requested_at": self._now_iso(),
                        }
                        self.db.set_state(self.PENDING_ZERO_KEY, pending_payload)
                        msg = (
                            f"{reason_text}. Требуется подтверждение обнуления {len(to_zero)} позиций "
                            f"на складе «{wh_info.name}» ({wh_info.id})."
                        )
                        self.logger.warning(msg)
                        self.db.finish_run(
                            run_id,
                            finished_at=self._now_iso(),
                            status="awaiting_confirmation",
                            warehouse_id=wh_info.id,
                            warehouse_name=wh_info.name,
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

                    if to_zero:
                        upd_res = await self.wb_client.update_stocks_resilient(
                            wh_info.id,
                            to_zero,
                            batch_size=self.settings.batch_size,
                        )
                        updated_count = len(upd_res.succeeded)
                        for f in upd_res.failed:
                            errors.append(
                                ErrorRecord(
                                    stage="wb_api",
                                    barcode=f.item.barcode,
                                    chrt_id=f.item.chrt_id,
                                    raw_value="0",
                                    reason_code=f"wb_http_{f.status_code}",
                                    message=f.error_body,
                                )
                            )
                    self.db.delete_state(self.PENDING_ZERO_KEY)
                    failed_count = len(errors)
                    status = "partial" if failed_count else "success"
                    msg = f"{reason_text}. Обнулено позиций: {updated_count}, без изменений (уже 0): {unchanged_count}."
                    self.logger.info(msg)
                    self.db.finish_run(
                        run_id,
                        finished_at=self._now_iso(),
                        status=status,
                        warehouse_id=wh_info.id,
                        warehouse_name=wh_info.name,
                        csv_status=csv_status_str,
                        total_csv_rows=0,
                        valid_csv_items=0,
                        matched_wb_items=matched_wb_items,
                        updated_count=updated_count,
                        unchanged_count=unchanged_count,
                        failed_count=failed_count,
                        message=msg,
                        errors=errors,
                    )
                    return run_id

                # Ветка 2: нормальный непустой CSV
                self.db.delete_state(self.PENDING_ZERO_KEY)

                by_chrt: dict[int, list[tuple[str, int]]] = {}
                for barcode, qty in csv_result.valid_stocks.items():
                    chrt_id = sku_to_chrt.get(barcode)
                    if chrt_id is None:
                        errors.append(
                            ErrorRecord(
                                stage="catalog",
                                barcode=barcode,
                                chrt_id=None,
                                raw_value=str(qty),
                                reason_code="not_found_in_wb",
                                message="Баркод отсутствует в карточках товаров WB",
                            )
                        )
                        continue
                    by_chrt.setdefault(chrt_id, []).append((barcode, qty))

                desired_items: list[StockUpdateItem] = []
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
                                    message=f"Разные остатки для одного размера WB chrtID={chrt_id} ({details})",
                                )
                            )
                        continue
                    rep_barcode, rep_qty = entries[0]
                    desired_items.append(
                        StockUpdateItem(chrt_id=chrt_id, barcode=rep_barcode, amount=rep_qty)
                    )

                matched_wb_items = len(desired_items)
                current_stocks = await self.wb_client.get_stocks(
                    wh_info.id,
                    [item.chrt_id for item in desired_items],
                )

                to_update = [
                    item
                    for item in desired_items
                    if current_stocks.get(item.chrt_id) != item.amount
                ]
                unchanged_count = len(desired_items) - len(to_update)

                if to_update:
                    upd_res = await self.wb_client.update_stocks_resilient(
                        wh_info.id,
                        to_update,
                        batch_size=self.settings.batch_size,
                    )
                    updated_count = len(upd_res.succeeded)
                    for f in upd_res.failed:
                        errors.append(
                            ErrorRecord(
                                stage="wb_api",
                                barcode=f.item.barcode,
                                chrt_id=f.item.chrt_id,
                                raw_value=str(f.item.amount),
                                reason_code=f"wb_http_{f.status_code}",
                                message=f.error_body,
                            )
                        )

                failed_count = len(errors)
                status = "partial" if failed_count > 0 else "success"
                msg = (
                    f"Склад «{wh_info.name}» ({wh_info.id}): обновлено {updated_count}, "
                    f"актуальны без изменений {unchanged_count}, проблемных/пропущенных {failed_count}."
                )
                self.logger.info("Проход #%d завершён: %s", run_id, msg)

                self.db.finish_run(
                    run_id,
                    finished_at=self._now_iso(),
                    status=status,
                    warehouse_id=wh_info.id,
                    warehouse_name=wh_info.name,
                    csv_status=csv_status_str,
                    total_csv_rows=total_csv_rows,
                    valid_csv_items=valid_csv_items,
                    matched_wb_items=matched_wb_items,
                    updated_count=updated_count,
                    unchanged_count=unchanged_count,
                    failed_count=failed_count,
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
                    warehouse_id=wh_info.id if wh_info else self.settings.warehouse_id,
                    warehouse_name=wh_info.name if wh_info else self.settings.warehouse_name,
                    csv_status=csv_status_str,
                    total_csv_rows=total_csv_rows,
                    valid_csv_items=valid_csv_items,
                    matched_wb_items=matched_wb_items,
                    updated_count=updated_count,
                    unchanged_count=unchanged_count,
                    failed_count=len(errors),
                    message=f"Сбой прохода: {exc}",
                    errors=errors,
                )
                return run_id
