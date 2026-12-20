from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass
from typing import Deque, Optional, Tuple

@dataclass
class _Slot:
    ts: float
    tokens: int
    actual: bool = False

class SlidingWindowRateLimiter:

    def __init__(self, rpm_limit: Optional[int] = None,
                 tpm_limit: Optional[int] = None,
                 window_seconds: float = 60.0):
        self.rpm_limit = rpm_limit
        self.tpm_limit = tpm_limit
        self.window_seconds = float(window_seconds)
        self._lock = threading.Lock()
        self._slots: Deque[_Slot] = deque()

    def _evict(self, now: float) -> None:
        cutoff = now - self.window_seconds
        while self._slots and self._slots[0].ts <= cutoff:
            self._slots.popleft()

    def _usage(self):
        count = len(self._slots)
        tokens = sum(s.tokens for s in self._slots)
        return count, tokens

    def reserve(self, estimated_tokens: int = 0) -> Tuple[bool, float, Optional[_Slot]]:
        now = time.time()
        est = max(int(estimated_tokens), 1)
        with self._lock:
            self._evict(now)
            count, tokens = self._usage()
            if self.rpm_limit is not None and count + 1 > self.rpm_limit:
                wait = self._slots[0].ts + self.window_seconds - now if self._slots else 0.1
                return False, max(wait, 0.01), None
            if self.tpm_limit is not None and tokens + est > self.tpm_limit:
                if count:
                    wait = self._slots[0].ts + self.window_seconds - now
                else:
                    # Single request estimate exceeds the whole TPM budget:
                    # let it through but charge the full estimate (avoid deadlock).
                    wait = 0.0
                if wait > 0:
                    return False, max(wait, 0.01), None
            slot = _Slot(ts=now, tokens=est)
            self._slots.append(slot)
            return True, 0.0, slot

    def complete(self, slot: Optional[_Slot], actual_tokens: Optional[int] = None) -> None:
        if slot is None or actual_tokens is None:
            return
        with self._lock:
            slot.tokens = max(int(actual_tokens), 1)
            slot.actual = True

    def snapshot(self) -> dict:
        now = time.time()
        with self._lock:
            self._evict(now)
            count, tokens = self._usage()
        return {
            "rpm_limit": self.rpm_limit,
            "tpm_limit": self.tpm_limit,
            "window_seconds": self.window_seconds,
            "window_requests": count,
            "window_tokens": tokens,
        }
