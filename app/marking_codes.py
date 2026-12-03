from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class MarkingCodeEntry:
    code: str
    gtin: str
    barcode: str


def extract_barcode_from_datamatrix(code: str) -> tuple[str, str] | None:
    """Извлекает (gtin, barcode) из GS1 DataMatrix вида 01<14 цифр GTIN>21..."""
    cleaned = code.strip()
    if len(cleaned) < 16 or not cleaned.startswith("01"):
        return None
    gtin = cleaned[2:16]
    if not gtin.isdigit():
        return None
    barcode = gtin.lstrip("0") or gtin
    return gtin, barcode


def load_marking_codes(file_path: Path) -> list[MarkingCodeEntry]:
    if not file_path.exists() or not file_path.is_file():
        return []

    raw_text = file_path.read_text(encoding="utf-8-sig")
    # Важно: не используем str.splitlines(), т.к. он режет по символу GS (\x1d) внутри кода!
    lines = re.split(r"\r?\n", raw_text)
    entries: list[MarkingCodeEntry] = []
    seen_codes: set[str] = set()

    for line in lines:
        code = line.strip()
        if not code or code in seen_codes:
            continue
        parsed = extract_barcode_from_datamatrix(code)
        if not parsed:
            continue
        gtin, barcode = parsed
        seen_codes.add(code)
        entries.append(MarkingCodeEntry(code=code, gtin=gtin, barcode=barcode))

    return entries
