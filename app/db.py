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
                """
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
    ) -> None:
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
