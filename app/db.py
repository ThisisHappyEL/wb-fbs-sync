from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class ErrorRecord:
    stage: str
    barcode: str
    chrt_id: int | None
    raw_value: str
    reason_code: str
    message: str


class Database:
    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        return conn

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS sync_runs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    started_at TEXT NOT NULL,
                    finished_at TEXT,
                    trigger TEXT NOT NULL,
                    status TEXT NOT NULL,
                    warehouse_id INTEGER,
                    warehouse_name TEXT,
                    csv_status TEXT,
                    total_csv_rows INTEGER NOT NULL DEFAULT 0,
                    valid_csv_items INTEGER NOT NULL DEFAULT 0,
                    matched_wb_items INTEGER NOT NULL DEFAULT 0,
                    updated_count INTEGER NOT NULL DEFAULT 0,
                    unchanged_count INTEGER NOT NULL DEFAULT 0,
                    failed_count INTEGER NOT NULL DEFAULT 0,
                    orders_subtracted_count INTEGER NOT NULL DEFAULT 0,
                    marked_assigned_count INTEGER NOT NULL DEFAULT 0,
                    details_json TEXT NOT NULL DEFAULT '{}',
                    message TEXT NOT NULL DEFAULT ''
                );

                CREATE TABLE IF NOT EXISTS run_errors (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id INTEGER NOT NULL REFERENCES sync_runs(id) ON DELETE CASCADE,
                    stage TEXT NOT NULL,
                    barcode TEXT NOT NULL,
                    chrt_id INTEGER,
                    raw_value TEXT NOT NULL DEFAULT '',
                    reason_code TEXT NOT NULL,
                    message TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_run_errors_run_id ON run_errors(run_id);

                CREATE TABLE IF NOT EXISTS app_state (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS marking_codes (
                    code TEXT PRIMARY KEY,
                    gtin TEXT NOT NULL,
                    barcode TEXT NOT NULL,
                    used_order_id INTEGER,
                    used_at TEXT
                );

                CREATE INDEX IF NOT EXISTS idx_marking_codes_barcode ON marking_codes(barcode);

                CREATE TABLE IF NOT EXISTS marked_orders (
                    order_id INTEGER PRIMARY KEY,
                    warehouse_id INTEGER NOT NULL,
                    barcode TEXT NOT NULL,
                    article TEXT NOT NULL,
                    supply_id TEXT,
                    sgtin_code TEXT,
                    status TEXT NOT NULL,
                    message TEXT NOT NULL DEFAULT '',
                    updated_at TEXT NOT NULL
                );
                """
            )
            cols = {
                row["name"]
                for row in conn.execute("PRAGMA table_info(sync_runs)").fetchall()
            }
            if "orders_subtracted_count" not in cols:
                conn.execute(
                    "ALTER TABLE sync_runs ADD COLUMN orders_subtracted_count INTEGER NOT NULL DEFAULT 0"
                )
            if "marked_assigned_count" not in cols:
                conn.execute(
                    "ALTER TABLE sync_runs ADD COLUMN marked_assigned_count INTEGER NOT NULL DEFAULT 0"
                )
            if "details_json" not in cols:
                conn.execute(
                    "ALTER TABLE sync_runs ADD COLUMN details_json TEXT NOT NULL DEFAULT '{}'"
                )

    def create_run(self, *, started_at: str, trigger: str) -> int:
        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO sync_runs (started_at, trigger, status)
                VALUES (?, ?, 'running')
                """,
                (started_at, trigger),
            )
            return int(cur.lastrowid)

    def finish_run(
        self,
        run_id: int,
        *,
        finished_at: str,
        status: str,
        warehouse_id: int | None,
        warehouse_name: str,
        csv_status: str,
        total_csv_rows: int,
        valid_csv_items: int,
        matched_wb_items: int,
        updated_count: int,
        unchanged_count: int,
        failed_count: int,
        message: str,
        errors: list[ErrorRecord],
        orders_subtracted_count: int = 0,
        marked_assigned_count: int = 0,
        details: dict[str, Any] | None = None,
    ) -> None:
        details_str = json.dumps(details or {}, ensure_ascii=False)
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE sync_runs
                SET finished_at = ?,
                    status = ?,
                    warehouse_id = ?,
                    warehouse_name = ?,
                    csv_status = ?,
                    total_csv_rows = ?,
                    valid_csv_items = ?,
                    matched_wb_items = ?,
                    updated_count = ?,
                    unchanged_count = ?,
                    failed_count = ?,
                    orders_subtracted_count = ?,
                    marked_assigned_count = ?,
                    details_json = ?,
                    message = ?
                WHERE id = ?
                """,
                (
                    finished_at,
                    status,
                    warehouse_id,
                    warehouse_name,
                    csv_status,
                    total_csv_rows,
                    valid_csv_items,
                    matched_wb_items,
                    updated_count,
                    unchanged_count,
                    failed_count,
                    orders_subtracted_count,
                    marked_assigned_count,
                    details_str,
                    message,
                    run_id,
                ),
            )
            if errors:
                conn.executemany(
                    """
                    INSERT INTO run_errors (
                        run_id, stage, barcode, chrt_id, raw_value, reason_code, message
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        (
                            run_id,
                            e.stage,
                            e.barcode,
                            e.chrt_id,
                            e.raw_value,
                            e.reason_code,
                            e.message,
                        )
                        for e in errors
                    ],
                )

    def get_latest_run(self) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM sync_runs ORDER BY id DESC LIMIT 1"
            ).fetchone()
            return dict(row) if row else None

    def get_recent_runs(self, limit: int = 20) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM sync_runs ORDER BY id DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [dict(r) for r in rows]

    def get_run_errors(self, run_id: int) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM run_errors WHERE run_id = ? ORDER BY id ASC",
                (run_id,),
            ).fetchall()
            return [dict(r) for r in rows]

    def set_state(self, key: str, value: Any) -> None:
        raw = json.dumps(value, ensure_ascii=False)
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO app_state (key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value
                """,
                (key, raw),
            )

    def get_state(self, key: str) -> Any:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT value FROM app_state WHERE key = ?",
                (key,),
            ).fetchone()
            if not row:
                return None
            return json.loads(row["value"])

    def delete_state(self, key: str) -> None:
        with self._connect() as conn:
            conn.execute("DELETE FROM app_state WHERE key = ?", (key,))

    def upsert_marking_codes(self, entries: list[tuple[str, str, str]]) -> None:
        """entries: list of (code, gtin, barcode)"""
        if not entries:
            return
        with self._connect() as conn:
            conn.executemany(
                """
                INSERT OR IGNORE INTO marking_codes (code, gtin, barcode)
                VALUES (?, ?, ?)
                """,
                entries,
            )

    def get_available_marking_code(self, barcode: str) -> str | None:
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT code FROM marking_codes
                WHERE barcode = ? AND used_order_id IS NULL
                ORDER BY rowid ASC LIMIT 1
                """,
                (barcode,),
            ).fetchone()
            return str(row["code"]) if row else None

    def mark_code_used(self, code: str, order_id: int, used_at: str) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE marking_codes
                SET used_order_id = ?, used_at = ?
                WHERE code = ?
                """,
                (order_id, used_at, code),
            )

    def get_marking_codes_summary(self) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT code, barcode, used_order_id, used_at FROM marking_codes ORDER BY rowid ASC"
            ).fetchall()
            return [dict(r) for r in rows]

    def get_marked_order(self, order_id: int) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM marked_orders WHERE order_id = ?",
                (order_id,),
            ).fetchone()
            return dict(row) if row else None

    def upsert_marked_order(
        self,
        *,
        order_id: int,
        warehouse_id: int,
        barcode: str,
        article: str,
        supply_id: str | None,
        sgtin_code: str | None,
        status: str,
        message: str,
        updated_at: str,
    ) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO marked_orders (
                    order_id, warehouse_id, barcode, article, supply_id, sgtin_code, status, message, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(order_id) DO UPDATE SET
                    supply_id = COALESCE(excluded.supply_id, marked_orders.supply_id),
                    sgtin_code = COALESCE(excluded.sgtin_code, marked_orders.sgtin_code),
                    status = excluded.status,
                    message = excluded.message,
                    updated_at = excluded.updated_at
                """,
                (
                    order_id,
                    warehouse_id,
                    barcode,
                    article,
                    supply_id,
                    sgtin_code,
                    status,
                    message,
                    updated_at,
                ),
            )

    def get_all_marked_orders(self) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM marked_orders ORDER BY order_id DESC"
            ).fetchall()
            return [dict(r) for r in rows]
