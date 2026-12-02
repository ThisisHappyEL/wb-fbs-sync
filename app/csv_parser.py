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
    raw_value: str
    reason_code: str
    message: str


@dataclass
class CsvParseResult:
    status: CsvStatus
    total_rows: int = 0
    valid_stocks: dict[str, int] = field(default_factory=dict)
    issues: list[CsvIssue] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)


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
    if len(first_row) >= 1:
        col0 = first_row[0].strip().lower()
        col1 = first_row[1].strip().lower() if len(first_row) > 1 else ""
        if col0 in {"баркод", "barcode", "sku"} or col1 in {"остаток", "stock", "amount", "qty"}:
            has_header = True

    data_rows = rows_with_line[1:] if has_header else rows_with_line
    if not data_rows:
        return CsvParseResult(status=CsvStatus.EMPTY)

    seen_values: dict[str, list[tuple[int, int]]] = {}
    issues: list[CsvIssue] = []
    warnings: list[str] = []

    for line_no, row in data_rows:
        if len(row) != 2:
            issues.append(
                CsvIssue(
                    line_number=line_no,
                    barcode=row[0].strip() if row else "",
                    raw_value=";".join(row),
                    reason_code="csv_invalid_columns",
                    message=f"Ожидалось 2 колонки, получено {len(row)}",
                )
            )
            continue

        barcode = row[0].strip()
        raw_qty = row[1].strip()

        if not barcode:
            issues.append(
                CsvIssue(
                    line_number=line_no,
                    barcode="",
                    raw_value=raw_qty,
                    reason_code="csv_empty_barcode",
                    message="Пустой баркод",
                )
            )
            continue

        if raw_qty == "":
            issues.append(
                CsvIssue(
                    line_number=line_no,
                    barcode=barcode,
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
                    raw_value=raw_qty,
                    reason_code="csv_negative_qty",
                    message=f"Отрицательный остаток: {qty}",
                )
            )
            continue

        seen_values.setdefault(barcode, []).append((line_no, qty))

    valid_stocks: dict[str, int] = {}
    for barcode, entries in seen_values.items():
        distinct_qtys = sorted({qty for _, qty in entries})
        if len(distinct_qtys) > 1:
            details = ", ".join(f"стр.{ln}={q}" for ln, q in entries)
            issues.append(
                CsvIssue(
                    line_number=entries[0][0],
                    barcode=barcode,
                    raw_value="; ".join(str(q) for _, q in entries),
                    reason_code="csv_duplicate_conflict",
                    message=f"Конфликт дубликата баркода ({details})",
                )
            )
        else:
            if len(entries) > 1:
                warnings.append(
                    f"Баркод {barcode} повторяется {len(entries)} раза с одинаковым остатком {distinct_qtys[0]}"
                )
            valid_stocks[barcode] = distinct_qtys[0]

    return CsvParseResult(
        status=CsvStatus.OK,
        total_rows=len(data_rows),
        valid_stocks=valid_stocks,
        issues=issues,
        warnings=warnings,
    )
