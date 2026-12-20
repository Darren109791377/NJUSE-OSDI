from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
import time
from typing import Any, Dict, Optional, Tuple

def canonical_request_key(query) -> str:
    payload = {
        "messages": getattr(query, "messages", None),
        "tools": getattr(query, "tools", None),
        "llms": getattr(query, "llms", None),
        "action_type": getattr(query, "action_type", None),
        "temperature": getattr(query, "temperature", None),
        "max_new_tokens": getattr(query, "max_new_tokens", None),
        "message_return_type": getattr(query, "message_return_type", None),
        "response_format": getattr(query, "response_format", None),
    }
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False, default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()

class LLMResponseCache:

    def __init__(self, db_path: str = "aios_state/cache.db", enabled: bool = True):
        self.enabled = enabled
        self.db_path = db_path
        self._lock = threading.Lock()
        self._conn = None
        self.hits = 0
        self.misses = 0
        self.saved_tokens = 0
        if not self.enabled:
            return
        parent = os.path.dirname(os.path.abspath(db_path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.execute(
            """CREATE TABLE IF NOT EXISTS llm_cache (
                   cache_key TEXT PRIMARY KEY,
                   response_json TEXT NOT NULL,
                   prompt_tokens INTEGER DEFAULT 0,
                   completion_tokens INTEGER DEFAULT 0,
                   total_tokens INTEGER DEFAULT 0,
                   created_at REAL,
                   hits INTEGER DEFAULT 0
               )"""
        )
        self._conn.commit()

    def get(self, key: str, count_miss: bool = True) -> Optional[Dict[str, Any]]:
        if not self.enabled or self._conn is None:
            return None
        with self._lock:
            row = self._conn.execute(
                "SELECT response_json, total_tokens FROM llm_cache WHERE cache_key=?",
                (key,),
            ).fetchone()
            if row is None:
                if count_miss:
                    self.misses += 1
                return None
            self.hits += 1
            self.saved_tokens += int(row[1] or 0)
            self._conn.execute(
                "UPDATE llm_cache SET hits = hits + 1 WHERE cache_key=?", (key,)
            )
            self._conn.commit()
        try:
            return json.loads(row[0])
        except Exception:
            return None

    def put(self, key: str, response_dict: Dict[str, Any],
            total_tokens: int = 0, prompt_tokens: int = 0,
            completion_tokens: int = 0) -> None:
        if not self.enabled or self._conn is None:
            return
        try:
            raw = json.dumps(response_dict, ensure_ascii=False, default=str)
        except Exception:
            return
        with self._lock:
            self._conn.execute(
                """INSERT OR REPLACE INTO llm_cache
                   (cache_key, response_json, prompt_tokens, completion_tokens,
                    total_tokens, created_at, hits)
                   VALUES (?, ?, ?, ?, ?, ?, 0)""",
                (key, raw, int(prompt_tokens or 0), int(completion_tokens or 0),
                 int(total_tokens or 0), time.time()),
            )
            self._conn.commit()

    def snapshot(self) -> dict:
        total = self.hits + self.misses
        return {
            "enabled": self.enabled,
            "hits": self.hits,
            "misses": self.misses,
            "hit_rate": (self.hits / total) if total else 0.0,
            "saved_tokens": self.saved_tokens,
        }

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.commit()
                self._conn.close()
            finally:
                self._conn = None
