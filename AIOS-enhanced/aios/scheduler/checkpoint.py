from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from typing import Any, Dict, List, Optional

class CheckpointStore:
    def __init__(self, db_path: str = "aios_state/checkpoint.db", enabled: bool = True):
        self.enabled = enabled
        self.db_path = db_path
        self._lock = threading.Lock()
        self._conn = None
        if not self.enabled:
            return
        parent = os.path.dirname(os.path.abspath(db_path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.execute(
            """CREATE TABLE IF NOT EXISTS request_checkpoint (
                   request_id TEXT PRIMARY KEY,
                   agent_name TEXT,
                   status TEXT NOT NULL,            -- pending/running/done/failed
                   messages_json TEXT,
                   meta_json TEXT,
                   response_json TEXT,
                   prompt_tokens INTEGER DEFAULT 0,
                   completion_tokens INTEGER DEFAULT 0,
                   total_tokens INTEGER DEFAULT 0,
                   created_at REAL,
                   started_at REAL,
                   finished_at REAL,
                   attempts INTEGER DEFAULT 0
               )"""
        )
        self._conn.commit()

    # -- lookup -----------------------------------------------------------
    def get(self, request_id: str) -> Optional[Dict[str, Any]]:
        if not self.enabled or self._conn is None:
            return None
        with self._lock:
            cur = self._conn.execute(
                "SELECT request_id, agent_name, status, messages_json, meta_json, "
                "response_json, prompt_tokens, completion_tokens, total_tokens, "
                "created_at, started_at, finished_at, attempts "
                "FROM request_checkpoint WHERE request_id=?",
                (request_id,),
            )
            row = cur.fetchone()
        if row is None:
            return None
        keys = ["request_id", "agent_name", "status", "messages_json", "meta_json",
                "response_json", "prompt_tokens", "completion_tokens", "total_tokens",
                "created_at", "started_at", "finished_at", "attempts"]
        return dict(zip(keys, row))

    def done_ids(self) -> List[str]:
        if not self.enabled or self._conn is None:
            return []
        with self._lock:
            rows = self._conn.execute(
                "SELECT request_id FROM request_checkpoint WHERE status='done'"
            ).fetchall()
        return [r[0] for r in rows]

    def progress(self) -> Dict[str, int]:
        if not self.enabled or self._conn is None:
            return {"total": 0, "done": 0, "failed": 0, "pending": 0, "running": 0}
        with self._lock:
            rows = self._conn.execute(
                "SELECT status, COUNT(*) FROM request_checkpoint GROUP BY status"
            ).fetchall()
        counts = {"total": 0, "done": 0, "failed": 0, "pending": 0, "running": 0}
        for status, n in rows:
            counts[status] = n
            counts["total"] += n
        return counts

    # -- writes -----------------------------------------------------------
    def mark_pending(self, request_id: str, agent_name: str = "",
                     messages: Any = None, meta: Dict[str, Any] | None = None) -> None:
        if not self.enabled or self._conn is None:
            return
        existing = self.get(request_id)
        if existing is not None:
            # Do not reset a completed request; leave it for resume lookup.
            if existing["status"] == "done":
                return
            with self._lock:
                self._conn.execute(
                    "UPDATE request_checkpoint SET status='pending' WHERE request_id=?",
                    (request_id,),
                )
                self._conn.commit()
            return
        try:
            messages_json = json.dumps(messages, ensure_ascii=False, default=str)
        except Exception:
            messages_json = None
        try:
            meta_json = json.dumps(meta or {}, ensure_ascii=False, default=str)
        except Exception:
            meta_json = "{}"
        with self._lock:
            self._conn.execute(
                """INSERT OR REPLACE INTO request_checkpoint
                   (request_id, agent_name, status, messages_json, meta_json,
                    response_json, created_at, attempts)
                   VALUES (?, ?, 'pending', ?, ?, NULL, ?, 0)""",
                (request_id, agent_name, messages_json, meta_json, time.time()),
            )
            self._conn.commit()

    def mark_running(self, request_id: str, attempt: int = 1) -> None:
        if not self.enabled or self._conn is None:
            return
        with self._lock:
            self._conn.execute(
                "UPDATE request_checkpoint SET status='running', started_at=?, "
                "attempts=? WHERE request_id=?",
                (time.time(), attempt, request_id),
            )
            self._conn.commit()

    def mark_done(self, request_id: str, response_dict: Dict[str, Any],
                  prompt_tokens: int = 0, completion_tokens: int = 0,
                  total_tokens: int = 0, attempts: int = 1) -> None:
        if not self.enabled or self._conn is None:
            return
        try:
            response_json = json.dumps(response_dict, ensure_ascii=False, default=str)
        except Exception:
            response_json = None
        with self._lock:
            self._conn.execute(
                """UPDATE request_checkpoint
                   SET status='done', response_json=?, prompt_tokens=?,
                       completion_tokens=?, total_tokens=?, finished_at=?,
                       attempts=?
                   WHERE request_id=?""",
                (response_json, int(prompt_tokens or 0), int(completion_tokens or 0),
                 int(total_tokens or 0), time.time(), attempts, request_id),
            )
            self._conn.commit()

    def mark_failed(self, request_id: str, attempts: int = 1) -> None:
        if not self.enabled or self._conn is None:
            return
        with self._lock:
            self._conn.execute(
                "UPDATE request_checkpoint SET status='failed', finished_at=?, "
                "attempts=? WHERE request_id=?",
                (time.time(), attempts, request_id),
            )
            self._conn.commit()

    def reset_all(self) -> None:
        if not self.enabled or self._conn is None:
            return
        with self._lock:
            self._conn.execute("DELETE FROM request_checkpoint")
            self._conn.commit()

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.commit()
                self._conn.close()
            finally:
                self._conn = None
