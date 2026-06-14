import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from typing import Optional

from config import AppConfig
from models import TaskState


_SCHEMA_TASKS = """
CREATE TABLE IF NOT EXISTS tasks (
    id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL,
    recipient TEXT NOT NULL,
    channel TEXT NOT NULL DEFAULT 'sms',
    payload TEXT NOT NULL DEFAULT '{}',
    state TEXT NOT NULL DEFAULT 'pending',
    attempt_count INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 5,
    next_retry_at TEXT,
    review_note TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""

_SCHEMA_ATTEMPTS = """
CREATE TABLE IF NOT EXISTS attempt_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id TEXT NOT NULL,
    attempt_number INTEGER NOT NULL,
    sim_result TEXT NOT NULL,
    error_message TEXT,
    created_at TEXT NOT NULL,
    FOREIGN KEY (task_id) REFERENCES tasks(id)
);
"""

_ACTIVE_STATES = (TaskState.PENDING, TaskState.RETRYING, TaskState.MANUAL_REDELIVERY)
_ACTIVE_STATES_SQL = "','".join(s.value for s in _ACTIVE_STATES)


class Database:
    def __init__(self, config: AppConfig):
        self._db_path = config.db_path
        self._lock = threading.Lock()
        self._local = threading.local()
        self._init_db()

    def _get_conn(self) -> sqlite3.Connection:
        if not hasattr(self._local, "conn") or self._local.conn is None:
            conn = sqlite3.connect(self._db_path, timeout=15)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA foreign_keys=ON")
            self._local.conn = conn
        return self._local.conn

    def _init_db(self):
        conn = self._get_conn()
        conn.executescript(_SCHEMA_TASKS)
        conn.executescript(_SCHEMA_ATTEMPTS)
        conn.commit()

    def create_task(
        self,
        idempotency_key: str,
        recipient: str,
        channel: str,
        payload: str,
        max_retries: int,
    ) -> tuple[dict, bool]:
        with self._lock:
            conn = self._get_conn()
            now = datetime.now(timezone.utc).isoformat()
            row = conn.execute(
                f"SELECT * FROM tasks WHERE idempotency_key = ? AND state IN ('{_ACTIVE_STATES_SQL}')",
                (idempotency_key,),
            ).fetchone()
            if row:
                return dict(row), False
            task_id = str(uuid.uuid4())
            conn.execute(
                "INSERT INTO tasks (id, idempotency_key, recipient, channel, payload, state, attempt_count, max_retries, next_retry_at, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?, 'pending', 0, ?, ?, ?, ?)",
                (task_id, idempotency_key, recipient, channel, payload, max_retries, now, now, now),
            )
            conn.commit()
            row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
            return dict(row), True

    def get_task_by_idempotency_key(self, idempotency_key: str) -> Optional[dict]:
        conn = self._get_conn()
        row = conn.execute(
            f"SELECT * FROM tasks WHERE idempotency_key = ? AND state IN ('{_ACTIVE_STATES_SQL}')",
            (idempotency_key,),
        ).fetchone()
        return dict(row) if row else None

    def get_task(self, task_id: str) -> Optional[dict]:
        conn = self._get_conn()
        row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
        return dict(row) if row else None

    def list_tasks(
        self,
        state: Optional[str] = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[dict], int]:
        conn = self._get_conn()
        if state:
            total = conn.execute(
                "SELECT COUNT(*) FROM tasks WHERE state = ?", (state,)
            ).fetchone()[0]
            rows = conn.execute(
                "SELECT * FROM tasks WHERE state = ? ORDER BY created_at DESC LIMIT ? OFFSET ?",
                (state, limit, offset),
            ).fetchall()
        else:
            total = conn.execute("SELECT COUNT(*) FROM tasks").fetchone()[0]
            rows = conn.execute(
                "SELECT * FROM tasks ORDER BY created_at DESC LIMIT ? OFFSET ?",
                (limit, offset),
            ).fetchall()
        return [dict(r) for r in rows], total

    def update_task_state(
        self,
        task_id: str,
        new_state: str,
        attempt_count: Optional[int] = None,
        next_retry_at: Optional[str] = None,
        review_note: Optional[str] = None,
    ):
        with self._lock:
            conn = self._get_conn()
            now = datetime.now(timezone.utc).isoformat()
            parts = ["state = ?", "updated_at = ?"]
            params = [new_state, now]
            if attempt_count is not None:
                parts.append("attempt_count = ?")
                params.append(attempt_count)
            if next_retry_at is not None:
                parts.append("next_retry_at = ?")
                params.append(next_retry_at)
            if review_note is not None:
                parts.append("review_note = ?")
                params.append(review_note)
            params.append(task_id)
            conn.execute(
                f"UPDATE tasks SET {', '.join(parts)} WHERE id = ?", params
            )
            conn.commit()

    def insert_attempt_log(
        self,
        task_id: str,
        attempt_number: int,
        sim_result: str,
        error_message: Optional[str] = None,
    ) -> dict:
        with self._lock:
            conn = self._get_conn()
            now = datetime.now(timezone.utc).isoformat()
            cursor = conn.execute(
                "INSERT INTO attempt_logs (task_id, attempt_number, sim_result, error_message, created_at) VALUES (?, ?, ?, ?, ?)",
                (task_id, attempt_number, sim_result, error_message, now),
            )
            conn.commit()
            row = conn.execute("SELECT * FROM attempt_logs WHERE id = ?", (cursor.lastrowid,)).fetchone()
            return dict(row)

    def get_attempt_logs(self, task_id: str) -> list[dict]:
        conn = self._get_conn()
        rows = conn.execute(
            "SELECT * FROM attempt_logs WHERE task_id = ? ORDER BY attempt_number ASC",
            (task_id,),
        ).fetchall()
        return [dict(r) for r in rows]

    def fetch_due_tasks(self, now_iso: str, limit: int = 100) -> list[dict]:
        conn = self._get_conn()
        rows = conn.execute(
            f"SELECT * FROM tasks WHERE state IN ('{_ACTIVE_STATES_SQL}') AND (next_retry_at IS NULL OR next_retry_at <= ?) ORDER BY next_retry_at ASC LIMIT ?",
            (now_iso, limit),
        ).fetchall()
        return [dict(r) for r in rows]
