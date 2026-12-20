"""FIFO scheduler (enhanced tree).

Behaviour-compatible with the stock AIOS FIFOScheduler (batch LLM requests per
``batch_interval``, process memory/storage/tool individually), but:
  * queue waits are event-driven (blocking ``Queue.get`` + stop sentinel)
    instead of the original 0.1s polling loops;
  * execution/lifecycle helpers are shared with RRScheduler via
    ``aios.scheduler.common`` (no more copy-pasted code).
"""
from __future__ import annotations

import logging
import time
from queue import Empty

from aios.scheduler.common import (
    blocking_get,
    cleanup_sentinels,
    execute_batch_syscalls,
    execute_single_syscall,
    resolve_queue,
    wake_queue,
)
from .base import BaseScheduler
from aios.hooks.stores.queue import STOP_SENTINEL

logger = logging.getLogger(__name__)


class FIFOScheduler(BaseScheduler):
    def __init__(
        self,
        llm,
        memory_manager,
        storage_manager,
        tool_manager,
        log_mode,
        get_llm_syscall,
        get_memory_syscall,
        get_storage_syscall,
        get_tool_syscall,
        batch_interval: float = 1.0,
    ):
        super().__init__(
            llm, memory_manager, storage_manager, tool_manager, log_mode,
            get_llm_syscall, get_memory_syscall, get_storage_syscall, get_tool_syscall,
        )
        self.batch_interval = batch_interval
        self._queues = {
            "llm": resolve_queue(get_llm_syscall),
            "memory": resolve_queue(get_memory_syscall),
            "storage": resolve_queue(get_storage_syscall),
            "tool": resolve_queue(get_tool_syscall),
        }

    # ---- LLM: batch window after the first (event-driven) arrival --------
    def process_llm_requests(self) -> None:
        q = self._queues["llm"]
        while self.active:
            first = blocking_get(q, self.get_llm_syscall)
            if first is None:
                continue
            batch = [first]
            deadline = time.time() + self.batch_interval
            if q is not None:
                while True:
                    remaining = deadline - time.time()
                    if remaining <= 0:
                        break
                    try:
                        item = q.get(block=True, timeout=remaining)
                    except Empty:
                        break
                    if item is STOP_SENTINEL:
                        self.active = False
                        break
                    batch.append(item)
            if batch:
                execute_batch_syscalls(self, batch, self.llm.execute_llm_syscalls, "LLM")

    def _other_loop(self, kind: str, executor, syscall_type: str) -> None:
        q = self._queues[kind]
        getter = getattr(self, f"get_{kind}_syscall")
        while self.active:
            syscall = blocking_get(q, getter)
            if syscall is None:
                continue
            execute_single_syscall(self, syscall, executor, syscall_type)

    def process_memory_requests(self) -> None:
        self._other_loop("memory", self.memory_manager.address_request, "Memory")

    def process_storage_requests(self) -> None:
        self._other_loop("storage", self.storage_manager.address_request, "Storage")

    def process_tool_requests(self) -> None:
        self._other_loop("tool", self.tool_manager.address_request, "Tool")

    def start(self) -> None:
        self.active = True
        self.start_processing_threads([
            self.process_llm_requests,
            self.process_memory_requests,
            self.process_storage_requests,
            self.process_tool_requests,
        ])

    def stop(self) -> None:
        self.active = False
        for q in self._queues.values():
            wake_queue(q)
        self.stop_processing_threads()
        for q in self._queues.values():
            cleanup_sentinels(q)
