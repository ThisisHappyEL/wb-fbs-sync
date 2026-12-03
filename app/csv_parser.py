from __future__ import annotations

import csv
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path


class CsvStatus(str, Enum):
    OK = "ok"
    MISSING = "missing"
    EMPTY = "empty"


@dataclass(frozen=True)
class CsvIssue:
    line_number: int | None
    barcode: str
    warehouse: str
    raw_value: str
    reason_code: str
    message: str


@dataclass
class CsvParseResult:
    status: CsvStatus
    total_rows: int = 0
    # warehouse_label -> {barcode: qty}; для 2-колоночного CSV используется ключ ""
    valid_stocks_by_warehouse: dict[str, dict[str, int]] = field(default_factory=dict)
    issues: list[CsvIssue] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    @property
    def valid_stocks(self) -> dict[str, int]:
        """Совместимость для односкладного режима."""
        merged: dict[str, int] = {}
        for wh_map in self.valid_stocks_by_warehouse.values():
            merged.update(wh_map)
        return merged

    @property
    def total_valid_items(self) -> int:
        return sum(len(wh_map) for wh_map in self.valid_stocks_by_warehouse.values())


def _decode_bytes(raw: bytes) -> str:
    for encoding in ("utf-8-sig", "cp1251"):
        try:
            return raw.decode(encoding)
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="replace")


def parse_stocks_csv(csv_path: Path) -> CsvParseResult:
    if not csv_path.exists() or not csv_path.is_file():
        return CsvParseResult(status=CsvStatus.MISSING)

    raw = csv_path.read_bytes()
    if not raw.strip():
        return CsvParseResult(status=CsvStatus.EMPTY)

    text = _decode_bytes(raw)
    lines = [ln for ln in text.splitlines() if ln.strip()]
    if not lines:
        return CsvParseResult(status=CsvStatus.EMPTY)

    reader = csv.reader(lines, delimiter=";")
    rows_with_line = [(idx, row) for idx, row in enumerate(reader, start=1)]
    if not rows_with_line:
        return CsvParseResult(status=CsvStatus.EMPTY)

    first_row = rows_with_line[0][1]
    has_header = False
    is_three_col = len(first_row) == 3
    if len(first_row) >= 2:
        col0 = first_row[0].strip().lower()
        col_last = first_row[-1].strip().lower()
        if col0 in {"баркод", "barcode", "sku"} or col_last in {"остаток", "stock", "amount", "qty"}:
            has_header = True

    data_rows = rows_with_line[1:] if has_header else rows_with_line
    if not data_rows:
        return CsvParseResult(status=CsvStatus.EMPTY)

    if not has_header:
        is_three_col = len(data_rows[0][1]) == 3

    seen_values: dict[tuple[str, str], list[tuple[int, int]]] = {}
    issues: list[CsvIssue] = []
    warnings: list[str] = []

    for line_no, row in data_rows:
        if len(row) not in (2, 3) or (is_three_col and len(row) != 3) or (not is_three_col and len(row) != 2):
            expected = 3 if is_three_col else 2
            issues.append(
                CsvIssue(
                    line_number=line_no,
                    barcode=row[0].strip() if row else "",
                    warehouse=row[1].strip() if len(row) >= 3 else "",
                    raw_value=";".join(row),
                    reason_code="csv_invalid_columns",
                    message=f"Ожидалось {expected} колонки, получено {len(row)}",
                )
            )
            continue

        if len(row) == 3:
            barcode, warehouse, raw_qty = row[0].strip(), row[1].strip(), row[2].strip()
        else:
            barcode, warehouse, raw_qty = row[0].strip(), "", row[1].strip()

        if not barcode:
            issues.append(
                CsvIssue(
                    line_number=line_no,
                    barcode="",
                    warehouse=warehouse,
                    raw_value=raw_qty,
                    reason_code="csv_empty_barcode",
                    message="Пустой баркод",
                )
            )
            continue

        if len(row) == 3 and not warehouse:
            issues.append(
                CsvIssue(
                    line_number=line_no,
                    barcode=barcode,
                    warehouse="",
                    raw_value=raw_qty,
                    reason_code="csv_empty_warehouse",
                    message="Не указан склад",
                )
            )
            continue

        if raw_qty == "":
            issues.append(
                CsvIssue(
                    line_number=line_no,
                    barcode=barcode,
                    warehouse=warehouse,
                    raw_value="",
                    reason_code="csv_empty_qty",
                    message="Пустое значение остатка",
                )
            )
            continue

        try:
            qty = int(raw_qty)
        except ValueError:
            issues.append(
                CsvIssue(
                    line_number=line_no,
                    barcode=barcode,
                    warehouse=warehouse,
                    raw_value=raw_qty,
                    reason_code="csv_non_integer",
                    message=f"Некорректное значение остатка: '{raw_qty}'",
                )
            )
            continue

        if qty < 0:
            issues.append(
                CsvIssue(
                    line_number=line_no,
                    barcode=barcode,
                    warehouse=warehouse,
                    raw_value=raw_qty,
                    reason_code="csv_negative_qty",
                    message=f"Отрицательный остаток: {qty}",
                )
            )
            continue

        seen_values.setdefault((warehouse, barcode), []).append((line_no, qty))

    valid_stocks_by_warehouse: dict[str, dict[str, int]] = {}
    for (warehouse, barcode), entries in seen_values.items():
        distinct_qtys = sorted({qty for _, qty in entries})
        if len(distinct_qtys) > 1:
            details = ", ".join(f"стр.{ln}={q}" for ln, q in entries)
            wh_label = f" [{warehouse}]" if warehouse else ""
            issues.append(
                CsvIssue(
                    line_number=entries[0][0],
                    barcode=barcode,
                    warehouse=warehouse,
                    raw_value="; ".join(str(q) for _, q in entries),
                    reason_code="csv_duplicate_conflict",
                    message=f"Конфликт дубликата баркода{wh_label} ({details})",
                )
            )
        else:
            if len(entries) > 1:
                wh_label = f" (склад '{warehouse}')" if warehouse else ""
                warnings.append(
                    f"Баркод {barcode}{wh_label} повторяется {len(entries)} раза с одинаковым остатком {distinct_qtys[0]}"
                )
            valid_stocks_by_warehouse.setdefault(warehouse, {})[barcode] = distinct_qtys[0]

    return CsvParseResult(
        status=CsvStatus.OK,
        total_rows=len(data_rows),
        valid_stocks_by_warehouse=valid_stocks_by_warehouse,
        issues=issues,
        warnings=warnings,
    )
