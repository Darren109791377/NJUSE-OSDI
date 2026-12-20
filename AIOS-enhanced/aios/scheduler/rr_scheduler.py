"""Round-Robin scheduler (enhanced tree) — genuine per-agent round robin.

The stock AIOS ``RRScheduler`` was misnamed: it only called
``set_time_limit(time_slice)`` (effective only on the HF streaming path) and
never rotated anything; its LLM loop also passed a *single* syscall to the
List-expecting batch executor (TypeError — the confirmed bug).

This implementation:
  * keeps syscalls in per-agent FIFO buckets;
  * dispatches one request per agent per round, rotating the starting agent,
    i.e. every agent gets an equal share of dispatch turns (fairness);
  * applies ``time_slice`` as the per-turn ``syscall.time_limit``;
  * executes each round through the shared batch helper (always a list);
  * uses event-driven blocking queue waits + stop sentinel (no polling).
"""
from __future__ import annotations

import logging
from collections import deque

from aios.scheduler.common import (
    blocking_get,
    cleanup_sentinels,
    drain_nowait,
    execute_batch_syscalls,
    execute_single_syscall,
    resolve_queue,
    wake_queue,
)
from .base import BaseScheduler

logger = logging.getLogger(__name__)


class RRScheduler(BaseScheduler):
    def __init__(self, *args, time_slice: float = 1, max_round_batch: int = 8, **kwargs):
        super().__init__(*args, **kwargs)
        self.time_slice = time_slice
        self.max_round_batch = max(int(max_round_batch), 1)
        self._queues = {
            "llm": resolve_queue(self.get_llm_syscall),
            "memory": resolve_queue(self.get_memory_syscall),
            "storage": resolve_queue(self.get_storage_syscall),
            "tool": resolve_queue(self.get_tool_syscall),
        }
        self._per_agent: dict[str, deque] = {}
        self._agents_order: list[str] = []
        self._rr_index = 0

    # ---- round-robin bookkeeping ----------------------------------------
    def _enqueue(self, syscall) -> None:
        agent = getattr(syscall, "agent_name", None) or "agent"
        if agent not in self._per_agent:
            self._per_agent[agent] = deque()
            self._agents_order.append(agent)
        self._per_agent[agent].append(syscall)

    def _drain_available(self) -> None:
        for item in drain_nowait(self._queues["llm"]):
            self._enqueue(item)

    def _has_pending(self) -> bool:
        return any(self._per_agent[a] for a in self._agents_order)

    def _next_round_batch(self) -> list:
        """One turn per agent, round-robin starting from ``self._rr_index``."""
        batch = []
        agents = [a for a in self._agents_order if self._per_agent[a]]
        if not agents:
            return batch
        n = len(agents)
        start = self._rr_index % n
        for i in range(n):
            if len(batch) >= self.max_round_batch:
                break
            agent = agents[(start + i) % n]
            dq = self._per_agent[agent]
            if dq:
                batch.append(dq.popleft())
        self._rr_index = (start + 1) % n
        # Drop empty agents from rotation order
        self._agents_order = [a for a in self._agents_order if self._per_agent[a]]
        return batch

    # ---- processing loops ------------------------------------------------
    def process_llm_requests(self) -> None:
        q = self._queues["llm"]
        while self.active:
            first = blocking_get(q, self.get_llm_syscall)
            if first is None:
                continue
            self._enqueue(first)
            self._drain_available()
            while self.active and self._has_pending():
                batch = self._next_round_batch()
                if batch:
                    execute_batch_syscalls(
                        self, batch, self.llm.execute_llm_syscalls, "LLM",
                        time_slice=self.time_slice,
                    )
                self._drain_available()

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
