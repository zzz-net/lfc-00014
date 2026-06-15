import sqlite3
import threading
import uuid
from datetime import datetime, timezone, timedelta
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

_SCHEMA_BATCH_ORDERS = """
CREATE TABLE IF NOT EXISTS batch_reissue_orders (
    id TEXT PRIMARY KEY,
    operator TEXT NOT NULL,
    operator_note TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'submitted',
    total_count INTEGER NOT NULL DEFAULT 0,
    eligible_count INTEGER NOT NULL DEFAULT 0,
    excluded_count INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""

_SCHEMA_BATCH_ITEMS = """
CREATE TABLE IF NOT EXISTS batch_reissue_items (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    recipient TEXT NOT NULL,
    channel TEXT NOT NULL,
    original_state TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'eligible',
    exclusion_reason TEXT,
    processing_result TEXT,
    created_at TEXT NOT NULL,
    FOREIGN KEY (order_id) REFERENCES batch_reissue_orders(id),
    FOREIGN KEY (task_id) REFERENCES tasks(id)
);
"""

_SCHEMA_BATCH_LOGS = """
CREATE TABLE IF NOT EXISTS batch_reissue_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT NOT NULL,
    task_id TEXT,
    action TEXT NOT NULL,
    result TEXT,
    operator TEXT NOT NULL,
    operator_note TEXT,
    created_at TEXT NOT NULL,
    FOREIGN KEY (order_id) REFERENCES batch_reissue_orders(id)
);
"""

_SCHEMA_BATCH_SNAPSHOTS = """
CREATE TABLE IF NOT EXISTS batch_reissue_snapshots (
    id TEXT PRIMARY KEY,
    candidate_task_ids TEXT NOT NULL,
    filter_conditions TEXT NOT NULL,
    eligible_count INTEGER NOT NULL DEFAULT 0,
    excluded_count INTEGER NOT NULL DEFAULT 0,
    preview_items TEXT,
    status TEXT NOT NULL DEFAULT 'active',
    consumed_by_order_id TEXT,
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""

_SENTINEL = object()

_IDEMPOTENCY_ACTIVE_STATES = (TaskState.PENDING, TaskState.RETRYING, TaskState.MANUAL_REDELIVERY)
_IDEMPOTENCY_ACTIVE_STATES_SQL = "','".join(s.value for s in _IDEMPOTENCY_ACTIVE_STATES)

_WORKER_ACTIVE_STATES = (TaskState.PENDING, TaskState.RETRYING)
_WORKER_ACTIVE_STATES_SQL = "','".join(s.value for s in _WORKER_ACTIVE_STATES)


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
        conn.executescript(_SCHEMA_BATCH_ORDERS)
        conn.executescript(_SCHEMA_BATCH_ITEMS)
        conn.executescript(_SCHEMA_BATCH_LOGS)
        conn.executescript(_SCHEMA_BATCH_SNAPSHOTS)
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
                f"SELECT * FROM tasks WHERE idempotency_key = ? AND state IN ('{_IDEMPOTENCY_ACTIVE_STATES_SQL}')",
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
            f"SELECT * FROM tasks WHERE idempotency_key = ? AND state IN ('{_IDEMPOTENCY_ACTIVE_STATES_SQL}')",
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
        next_retry_at: Optional[str] = _SENTINEL,
        review_note: Optional[str] = _SENTINEL,
    ):
        with self._lock:
            conn = self._get_conn()
            now = datetime.now(timezone.utc).isoformat()
            parts = ["state = ?", "updated_at = ?"]
            params = [new_state, now]
            if attempt_count is not None:
                parts.append("attempt_count = ?")
                params.append(attempt_count)
            if next_retry_at is not _SENTINEL:
                parts.append("next_retry_at = ?")
                params.append(next_retry_at)
            if review_note is not _SENTINEL:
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
            f"SELECT * FROM tasks WHERE state IN ('{_WORKER_ACTIVE_STATES_SQL}') AND (next_retry_at IS NULL OR next_retry_at <= ?) ORDER BY next_retry_at ASC LIMIT ?",
            (now_iso, limit),
        ).fetchall()
        return [dict(r) for r in rows]

    def claim_task(self, task_id: str, expected_next_retry_at: Optional[str]) -> bool:
        with self._lock:
            conn = self._get_conn()
            now = datetime.now(timezone.utc).isoformat()
            far_future = (datetime.now(timezone.utc) + timedelta(days=365)).isoformat()
            if expected_next_retry_at is None:
                cursor = conn.execute(
                    f"UPDATE tasks SET next_retry_at = ?, updated_at = ? WHERE id = ? AND state IN ('{_WORKER_ACTIVE_STATES_SQL}') AND next_retry_at IS NULL",
                    (far_future, now, task_id),
                )
            else:
                cursor = conn.execute(
                    f"UPDATE tasks SET next_retry_at = ?, updated_at = ? WHERE id = ? AND state IN ('{_WORKER_ACTIVE_STATES_SQL}') AND next_retry_at = ?",
                    (far_future, now, task_id, expected_next_retry_at),
                )
            conn.commit()
            return cursor.rowcount == 1

    def filter_candidates(
        self,
        state: Optional[str] = None,
        channel: Optional[str] = None,
        created_from: Optional[str] = None,
        created_to: Optional[str] = None,
        limit: int = 100,
    ) -> list[dict]:
        conn = self._get_conn()
        conditions = []
        params = []
        if state:
            conditions.append("state = ?")
            params.append(state)
        if channel:
            conditions.append("channel = ?")
            params.append(channel)
        if created_from:
            conditions.append("created_at >= ?")
            params.append(created_from)
        if created_to:
            conditions.append("created_at <= ?")
            params.append(created_to)
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        params.append(limit)
        rows = conn.execute(
            f"SELECT * FROM tasks {where} ORDER BY created_at DESC LIMIT ?",
            params,
        ).fetchall()
        return [dict(r) for r in rows]

    def find_active_task_by_idempotency_key(self, idempotency_key: str) -> Optional[dict]:
        conn = self._get_conn()
        row = conn.execute(
            f"SELECT * FROM tasks WHERE idempotency_key = ? AND state IN ('{_IDEMPOTENCY_ACTIVE_STATES_SQL}')",
            (idempotency_key,),
        ).fetchone()
        return dict(row) if row else None

    def create_batch_order(
        self,
        operator: str,
        operator_note: str,
        status: str,
        total_count: int,
        eligible_count: int,
        excluded_count: int,
    ) -> dict:
        with self._lock:
            conn = self._get_conn()
            now = datetime.now(timezone.utc).isoformat()
            order_id = str(uuid.uuid4())
            conn.execute(
                "INSERT INTO batch_reissue_orders (id, operator, operator_note, status, total_count, eligible_count, excluded_count, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (order_id, operator, operator_note, status, total_count, eligible_count, excluded_count, now, now),
            )
            conn.commit()
            row = conn.execute("SELECT * FROM batch_reissue_orders WHERE id = ?", (order_id,)).fetchone()
            return dict(row)

    def get_batch_order(self, order_id: str) -> Optional[dict]:
        conn = self._get_conn()
        row = conn.execute("SELECT * FROM batch_reissue_orders WHERE id = ?", (order_id,)).fetchone()
        return dict(row) if row else None

    def list_batch_orders(self, limit: int = 50, offset: int = 0) -> tuple[list[dict], int]:
        conn = self._get_conn()
        total = conn.execute("SELECT COUNT(*) FROM batch_reissue_orders").fetchone()[0]
        rows = conn.execute(
            "SELECT * FROM batch_reissue_orders ORDER BY created_at DESC LIMIT ? OFFSET ?",
            (limit, offset),
        ).fetchall()
        return [dict(r) for r in rows], total

    def update_batch_order_status(self, order_id: str, status: str):
        with self._lock:
            conn = self._get_conn()
            now = datetime.now(timezone.utc).isoformat()
            conn.execute(
                "UPDATE batch_reissue_orders SET status = ?, updated_at = ? WHERE id = ?",
                (status, now, order_id),
            )
            conn.commit()

    def insert_batch_item(
        self,
        order_id: str,
        task_id: str,
        idempotency_key: str,
        recipient: str,
        channel: str,
        original_state: str,
        status: str,
        exclusion_reason: Optional[str] = None,
    ) -> dict:
        with self._lock:
            conn = self._get_conn()
            now = datetime.now(timezone.utc).isoformat()
            cursor = conn.execute(
                "INSERT INTO batch_reissue_items (order_id, task_id, idempotency_key, recipient, channel, original_state, status, exclusion_reason, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (order_id, task_id, idempotency_key, recipient, channel, original_state, status, exclusion_reason, now),
            )
            conn.commit()
            row = conn.execute("SELECT * FROM batch_reissue_items WHERE id = ?", (cursor.lastrowid,)).fetchone()
            return dict(row)

    def get_batch_items(self, order_id: str) -> list[dict]:
        conn = self._get_conn()
        rows = conn.execute(
            "SELECT * FROM batch_reissue_items WHERE order_id = ? ORDER BY id ASC",
            (order_id,),
        ).fetchall()
        return [dict(r) for r in rows]

    def find_active_batch_occupancy(self, task_id: str, exclude_order_id: Optional[str] = None) -> Optional[dict]:
        conn = self._get_conn()
        from models import BatchOrderStatus, BatchItemStatus
        active_order_statuses = (
            BatchOrderStatus.SUBMITTED.value,
            BatchOrderStatus.PROCESSING.value,
            BatchOrderStatus.IMPORTED.value,
        )
        pending_item_statuses = (
            BatchItemStatus.PENDING.value,
            BatchItemStatus.ELIGIBLE.value,
        )
        if exclude_order_id:
            row = conn.execute(
                "SELECT bi.*, bro.status AS order_status FROM batch_reissue_items bi "
                "JOIN batch_reissue_orders bro ON bi.order_id = bro.id "
                "WHERE bi.task_id = ? AND bi.order_id != ? "
                "AND bro.status IN (?, ?, ?) AND bi.status IN (?, ?) "
                "LIMIT 1",
                (task_id, exclude_order_id) + active_order_statuses + pending_item_statuses,
            ).fetchone()
        else:
            row = conn.execute(
                "SELECT bi.*, bro.status AS order_status FROM batch_reissue_items bi "
                "JOIN batch_reissue_orders bro ON bi.order_id = bro.id "
                "WHERE bi.task_id = ? "
                "AND bro.status IN (?, ?, ?) AND bi.status IN (?, ?) "
                "LIMIT 1",
                (task_id,) + active_order_statuses + pending_item_statuses,
            ).fetchone()
        return dict(row) if row else None

    def update_batch_item_status(
        self,
        item_id: int,
        status: str,
        processing_result: Optional[str] = None,
    ):
        with self._lock:
            conn = self._get_conn()
            if processing_result is not None:
                conn.execute(
                    "UPDATE batch_reissue_items SET status = ?, processing_result = ? WHERE id = ?",
                    (status, processing_result, item_id),
                )
            else:
                conn.execute(
                    "UPDATE batch_reissue_items SET status = ? WHERE id = ?",
                    (status, item_id),
                )
            conn.commit()

    def insert_batch_log(
        self,
        order_id: str,
        task_id: Optional[str],
        action: str,
        result: Optional[str],
        operator: str,
        operator_note: Optional[str],
    ) -> dict:
        with self._lock:
            conn = self._get_conn()
            now = datetime.now(timezone.utc).isoformat()
            cursor = conn.execute(
                "INSERT INTO batch_reissue_logs (order_id, task_id, action, result, operator, operator_note, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (order_id, task_id, action, result, operator, operator_note, now),
            )
            conn.commit()
            row = conn.execute("SELECT * FROM batch_reissue_logs WHERE id = ?", (cursor.lastrowid,)).fetchone()
            return dict(row)

    def get_batch_logs(self, order_id: str) -> list[dict]:
        conn = self._get_conn()
        rows = conn.execute(
            "SELECT * FROM batch_reissue_logs WHERE order_id = ? ORDER BY id ASC",
            (order_id,),
        ).fetchall()
        return [dict(r) for r in rows]

    def create_preview_snapshot(
        self,
        candidate_task_ids: list[str],
        filter_conditions: dict,
        eligible_count: int,
        excluded_count: int,
        preview_items: list[dict],
        ttl_seconds: int,
    ) -> dict:
        import json as _json
        with self._lock:
            conn = self._get_conn()
            now = datetime.now(timezone.utc)
            snapshot_id = str(uuid.uuid4())
            expires_at = (now + timedelta(seconds=ttl_seconds)).isoformat()
            now_iso = now.isoformat()
            conn.execute(
                "INSERT INTO batch_reissue_snapshots "
                "(id, candidate_task_ids, filter_conditions, eligible_count, excluded_count, "
                "preview_items, status, consumed_by_order_id, created_at, expires_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, 'active', NULL, ?, ?, ?)",
                (
                    snapshot_id,
                    _json.dumps(candidate_task_ids, ensure_ascii=False),
                    _json.dumps(filter_conditions, ensure_ascii=False),
                    eligible_count,
                    excluded_count,
                    _json.dumps(preview_items, ensure_ascii=False),
                    now_iso,
                    expires_at,
                    now_iso,
                ),
            )
            conn.commit()
            row = conn.execute("SELECT * FROM batch_reissue_snapshots WHERE id = ?", (snapshot_id,)).fetchone()
            return dict(row)

    def get_preview_snapshot(self, snapshot_id: str) -> Optional[dict]:
        import json as _json
        conn = self._get_conn()
        row = conn.execute("SELECT * FROM batch_reissue_snapshots WHERE id = ?", (snapshot_id,)).fetchone()
        if not row:
            return None
        d = dict(row)
        d["candidate_task_ids"] = _json.loads(d["candidate_task_ids"])
        d["filter_conditions"] = _json.loads(d["filter_conditions"])
        d["preview_items"] = _json.loads(d["preview_items"]) if d.get("preview_items") else []
        return d

    def update_snapshot_status(
        self,
        snapshot_id: str,
        status: str,
        consumed_by_order_id: Optional[str] = None,
    ):
        with self._lock:
            conn = self._get_conn()
            now = datetime.now(timezone.utc).isoformat()
            if consumed_by_order_id is not None:
                conn.execute(
                    "UPDATE batch_reissue_snapshots SET status = ?, consumed_by_order_id = ?, updated_at = ? WHERE id = ?",
                    (status, consumed_by_order_id, now, snapshot_id),
                )
            else:
                conn.execute(
                    "UPDATE batch_reissue_snapshots SET status = ?, updated_at = ? WHERE id = ?",
                    (status, now, snapshot_id),
                )
            conn.commit()

    def mark_snapshot_expired_if_needed(self, snapshot_id: str) -> bool:
        conn = self._get_conn()
        now = datetime.now(timezone.utc).isoformat()
        cursor = conn.execute(
            "UPDATE batch_reissue_snapshots SET status = 'expired', updated_at = ? "
            "WHERE id = ? AND status = 'active' AND expires_at <= ?",
            (now, snapshot_id, now),
        )
        conn.commit()
        return cursor.rowcount > 0

    def list_active_snapshots(self) -> list[dict]:
        import json as _json
        conn = self._get_conn()
        rows = conn.execute(
            "SELECT * FROM batch_reissue_snapshots WHERE status = 'active' ORDER BY created_at DESC"
        ).fetchall()
        result = []
        for row in rows:
            d = dict(row)
            d["candidate_task_ids"] = _json.loads(d["candidate_task_ids"])
            d["filter_conditions"] = _json.loads(d["filter_conditions"])
            d["preview_items"] = _json.loads(d["preview_items"]) if d.get("preview_items") else []
            result.append(d)
        return result

    def get_snapshot_by_order_id(self, order_id: str) -> Optional[dict]:
        import json as _json
        conn = self._get_conn()
        row = conn.execute(
            "SELECT * FROM batch_reissue_snapshots WHERE consumed_by_order_id = ?",
            (order_id,),
        ).fetchone()
        if not row:
            return None
        d = dict(row)
        d["candidate_task_ids"] = _json.loads(d["candidate_task_ids"])
        d["filter_conditions"] = _json.loads(d["filter_conditions"])
        d["preview_items"] = _json.loads(d["preview_items"]) if d.get("preview_items") else []
        return d
