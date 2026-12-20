from __future__ import annotations

import concurrent.futures
import heapq
import json
import logging
import os
import random
import threading
import time
import traceback
from queue import Empty, Queue
from typing import Any, Dict, List, Optional, Tuple

from cerebrum.llm.apis import LLMResponse

from .base import BaseScheduler
from .cache import LLMResponseCache, canonical_request_key
from .checkpoint import CheckpointStore
from .common import (
    blocking_get as _common_blocking_get,
    cleanup_sentinels,
    resolve_queue,
    wake_queue,
)
from .meta import ScheduleMeta
from .rate_limiter import SlidingWindowRateLimiter

logger = logging.getLogger(__name__)

_DEFAULT_BUDGET_GROUPS: Dict[str, Dict[str, Any]] = {}

# kept for backward compatibility with any external imports
_find_queue = resolve_queue

class PriorityScheduler(BaseScheduler):
    def __init__(
        self,
        llm,
        memory_manager,
        storage_manager,
        tool_manager,
        log_mode: str,
        get_llm_syscall,
        get_memory_syscall,
        get_storage_syscall,
        get_tool_syscall,
        strategy: str = "priority",            # "priority" | "edf"
        aging_rate: float = 0.5,               # priority points / second of ready-wait (0 disables)
        max_concurrent_requests: int = 8,
        poll_timeout: float = 0.2,
        rpm_limit: Optional[int] = None,
        tpm_limit: Optional[int] = None,
        rate_window_seconds: float = 60.0,
        max_retries: int = 3,
        retry_base_delay: float = 1.0,
        retry_max_delay: float = 30.0,
        retry_jitter: float = 0.5,
        checkpoint_enabled: bool = True,
        checkpoint_path: str = "aios_state/checkpoint.db",
        cache_enabled: bool = True,
        cache_path: str = "aios_state/cache.db",
        budget_groups: Optional[Dict[str, Dict[str, Any]]] = None,
        metrics_path: Optional[str] = None,
        estimated_tokens_per_request: int = 400,
    ):
        super().__init__(
            llm, memory_manager, storage_manager, tool_manager, log_mode,
            get_llm_syscall, get_memory_syscall, get_storage_syscall, get_tool_syscall,
        )
        self.strategy = (strategy or "priority").lower()
        if self.strategy not in ("priority", "edf"):
            raise ValueError(f"Unknown scheduler strategy: {strategy}")
        self.aging_rate = float(aging_rate or 0.0)
        self.max_concurrent_requests = max(int(max_concurrent_requests), 1)
        self.poll_timeout = float(poll_timeout)

        # --- resource controls ------------------------------------------
        self.rate_limiter = SlidingWindowRateLimiter(rpm_limit, tpm_limit, rate_window_seconds)
        self.max_retries = int(max_retries)
        self.retry_base_delay = float(retry_base_delay)
        self.retry_max_delay = float(retry_max_delay)
        self.retry_jitter = float(retry_jitter)
        self._budget_config = dict(budget_groups or {})
        self._budgets: Dict[str, Dict[str, Any]] = {}
        for group, cfg in self._budget_config.items():
            self._budgets[group] = {
                "token_budget": cfg.get("token_budget"),
                "window_seconds": float(cfg.get("window_seconds", 60.0)),
                "used": 0,
                "window_start": time.time(),
            }

        # --- persistence / cache ----------------------------------------
        self.checkpoint = CheckpointStore(checkpoint_path, enabled=checkpoint_enabled)
        self.cache = LLMResponseCache(cache_path, enabled=cache_enabled)
        self.metrics_path = metrics_path
        self._metrics_lock = threading.Lock()
        self._records: List[Dict[str, Any]] = []
        self.estimated_tokens_per_request = int(estimated_tokens_per_request)
        if metrics_path:
            parent = os.path.dirname(os.path.abspath(metrics_path))
            if parent:
                os.makedirs(parent, exist_ok=True)
            # start a fresh metrics file per scheduler run
            open(metrics_path, "w", encoding="utf-8").close()

        # --- ready queue / dependency bookkeeping -----------------------
        self._cond = threading.Condition()
        self._ready: List[Tuple[Tuple, int, Any]] = []
        self._seq = 0
        self._blocked: Dict[str, set] = {}
        self._blocked_syscalls: Dict[str, Any] = {}
        self._dependents: Dict[str, List[str]] = {}
        self._completed_ids: set = set()
        self._inflight: Dict[str, Any] = {}
        self._inflight_count: int = 0

        # Counters
        self._counters = {
            "submitted": 0,
            "completed": 0,
            "cache_hits": 0,
            "checkpoint_hits": 0,
            "retries": 0,
            "rate_limited_429": 0,
            "budget_deferrals": 0,
            "dep_blocked": 0,
        }

        # queue objects (for event-driven blocking waits; fall back to getters)
        self._queues = {
            "llm": resolve_queue(get_llm_syscall),
            "memory": resolve_queue(get_memory_syscall),
            "storage": resolve_queue(get_storage_syscall),
            "tool": resolve_queue(get_tool_syscall),
        }
        self._pool: Optional[concurrent.futures.ThreadPoolExecutor] = None
        self._threads: List[threading.Thread] = []
        self._run_started_at: Optional[float] = None

    # ------------------------------------------------------------------ #
    # logging helper (compatible with SchedulerLogger)
    # ------------------------------------------------------------------ #
    def _log(self, message: str, level: str = "info") -> None:
        try:
            self.logger.log(message, level)
        except Exception:
            logger.info(message)

    # ------------------------------------------------------------------ #
    # metadata / ordering helpers
    # ------------------------------------------------------------------ #
    def _sort_key(self, syscall) -> Tuple:
        priority = getattr(syscall, "priority", None)
        if priority is None:
            priority = 5
        deadline = getattr(syscall, "deadline", None)
        dkey = deadline if deadline is not None else float("inf")
        if self.strategy == "edf":
            return (dkey, -int(priority))
        return (-int(priority), dkey)

    def _effective_priority(self, syscall, now: float) -> float:
        priority = getattr(syscall, "priority", None)
        priority = 5 if priority is None else int(priority)
        if self.aging_rate > 0 and self.strategy == "priority":
            ready_since = getattr(syscall, "_ready_since", None) or now
            priority = min(10.0, priority + self.aging_rate * max(now - ready_since, 0.0))
        return priority

    def _dynamic_key(self, syscall, now: float) -> Tuple:
        deadline = getattr(syscall, "deadline", None)
        dkey = deadline if deadline is not None else float("inf")
        if self.strategy == "edf":
            priority = getattr(syscall, "priority", None)
            priority = 5 if priority is None else int(priority)
            return (dkey, -priority)
        return (-self._effective_priority(syscall, now), dkey)

    def _next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def _estimate_tokens(self, syscall) -> int:
        try:
            messages = syscall.query.messages
            prompt_chars = sum(len(str(m.get("content", ""))) for m in messages)
            prompt_est = prompt_chars // 4
            max_new = getattr(syscall.query, "max_new_tokens", None) or 200
            return max(prompt_est + min(int(max_new), 512), 50)
        except Exception:
            return self.estimated_tokens_per_request

    # ------------------------------------------------------------------ #
    # budget helpers
    # ------------------------------------------------------------------ #
    def _budget_allow_locked(self, syscall, now: float) -> bool:
        group = getattr(syscall, "budget_group", "default")
        state = self._budgets.get(group)
        if state is None or state["token_budget"] is None:
            return True
        if now - state["window_start"] >= state["window_seconds"]:
            state["window_start"] = now
            state["used"] = 0
        return state["used"] < state["token_budget"]

    def _budget_next_window_locked(self, syscall, now: float) -> float:
        group = getattr(syscall, "budget_group", "default")
        state = self._budgets.get(group)
        if state is None:
            return 0.0
        return max(state["window_start"] + state["window_seconds"] - now, 0.01)

    def _consume_budget(self, group: str, tokens: int) -> None:
        state = self._budgets.get(group)
        if state is None:
            return
        with self._cond:
            state["used"] += int(tokens or 0)

    def _select_ready_locked(self) -> Tuple[Optional[Any], Optional[float]]:
        now = time.time()
        items = self._ready
        self._ready = []
        keep: List[Tuple[Tuple, int, Any]] = []
        chosen = None
        chosen_key = None
        wait_hint: Optional[float] = None

        def _note_wait(w):
            nonlocal wait_hint
            if w is not None and w > 0 and (wait_hint is None or w < wait_hint):
                wait_hint = w

        for item in items:
            _, seq, sc = item
            not_before = getattr(sc, "_next_eligible", 0.0)
            if not_before > now:
                _note_wait(not_before - now)
                keep.append(item)
                continue
            if not self._budget_allow_locked(sc, now):
                w = self._budget_next_window_locked(sc, now)
                _note_wait(w)
                sc._next_eligible = now + w
                if not getattr(sc, "_budget_defer_counted", False):
                    sc._budget_defer_counted = True
                    self._counters["budget_deferrals"] += 1
                keep.append(item)
                continue
            key = (self._dynamic_key(sc, now), seq)
            if chosen_key is None or key < chosen_key:
                if chosen is not None:
                    keep.append(chosen)
                chosen = item
                chosen_key = key
            else:
                keep.append(item)
        for it in keep:
            heapq.heappush(self._ready, it)
        return chosen, wait_hint

    # ------------------------------------------------------------------ #
    # accept / dependency bookkeeping
    # ------------------------------------------------------------------ #
    def _accept_syscall(self, syscall) -> None:
        meta = getattr(syscall, "schedule_meta", None)
        if not isinstance(meta, ScheduleMeta):
            meta = ScheduleMeta()
        request_id = (
            getattr(syscall, "request_id", None)
            or (meta.request_id if meta.request_id else None)
            or f"{getattr(syscall, 'agent_name', 'agent')}:{syscall.get_pid()}"
        )
        syscall.request_id = request_id
        if syscall.get_priority() is None:
            syscall.set_priority(meta.priority)
        syscall.priority = syscall.get_priority() if syscall.get_priority() is not None else meta.priority
        syscall.deadline = meta.deadline
        syscall.budget_group = meta.budget_group or "default"
        syscall.depends_on = list(meta.depends_on or [])
        syscall.retries = 0
        syscall.request_source = None
        if syscall.get_created_time() is None:
            syscall.set_created_time(time.time())

        with self._metrics_lock:
            self._counters["submitted"] += 1

        # --- checkpoint lookup (resume after restart) ---
        if self.checkpoint.enabled:
            row = self.checkpoint.get(request_id)
            if row and row["status"] == "done" and row.get("response_json"):
                try:
                    resp_dict = json.loads(row["response_json"])
                    resp = LLMResponse(**resp_dict)
                except Exception:
                    resp = None
                if resp is not None:
                    with self._metrics_lock:
                        self._counters["checkpoint_hits"] += 1
                    self._finalize(syscall, resp, source="checkpoint",
                                   prompt_tokens=row.get("prompt_tokens") or 0,
                                   completion_tokens=row.get("completion_tokens") or 0,
                                   total_tokens=row.get("total_tokens") or 0,
                                   retries=0)
                    return
            self.checkpoint.mark_pending(
                request_id,
                agent_name=getattr(syscall, "agent_name", ""),
                messages=getattr(getattr(syscall, "query", None), "messages", None),
                meta={
                    "priority": syscall.priority,
                    "deadline": syscall.deadline,
                    "depends_on": syscall.depends_on,
                    "budget_group": syscall.budget_group,
                },
            )

        with self._cond:
            if request_id in self._inflight:
                # duplicate submission of an in-flight request: ignore (dedup)
                logger.warning("Duplicate in-flight request id %s ignored", request_id)
                return
            self._inflight[request_id] = syscall
            pending_deps = [d for d in syscall.depends_on if d not in self._completed_ids]
            if not pending_deps:
                syscall._ready_since = time.time()
                syscall._next_eligible = 0.0
                heapq.heappush(self._ready, (self._sort_key(syscall), self._next_seq(), syscall))
            else:
                self._blocked[request_id] = set(pending_deps)
                self._blocked_syscalls[request_id] = syscall
                for dep in pending_deps:
                    self._dependents.setdefault(dep, []).append(request_id)
                self._counters["dep_blocked"] += 1
            self._cond.notify_all()

    def _complete_locked(self, request_id: str) -> None:
        self._completed_ids.add(request_id)
        self._inflight.pop(request_id, None)
        for dep_rid in self._dependents.pop(request_id, []):
            sc = self._blocked_syscalls.get(dep_rid)
            if sc is None:
                continue
            deps = self._blocked.get(dep_rid)
            if deps is not None:
                deps.discard(request_id)
            if not deps:
                self._blocked.pop(dep_rid, None)
                self._blocked_syscalls.pop(dep_rid, None)
                sc._ready_since = time.time()
                sc._next_eligible = 0.0
                heapq.heappush(self._ready, (self._sort_key(sc), self._next_seq(), sc))
        self._cond.notify_all()

    # ------------------------------------------------------------------ #
    # metrics
    # ------------------------------------------------------------------ #
    def _record(self, record: Dict[str, Any]) -> None:
        with self._metrics_lock:
            self._records.append(record)
            if self.metrics_path:
                try:
                    with open(self.metrics_path, "a", encoding="utf-8") as fh:
                        fh.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")
                except Exception:
                    pass

    def _finalize(self, syscall, response: LLMResponse, source: str = "llm",
                  prompt_tokens: int = 0, completion_tokens: int = 0,
                  total_tokens: int = 0, retries: int = 0) -> None:
        now = time.time()
        start_time = syscall.get_start_time() or now
        created = syscall.get_created_time() or now
        deadline = getattr(syscall, "deadline", None)
        dispatch_time = getattr(syscall, "dispatch_time", None) or syscall.get_start_time() or now
        syscall.set_status("done")
        syscall.set_response(response)
        if syscall.get_end_time() is None:
            syscall.set_end_time(now)

        # Persist completion in the checkpoint BEFORE waking the waiting agent,
        # so a crash immediately after the agent sees its result still has the
        # request recorded as done.
        if self.checkpoint.enabled:
            resp_dict = {
                "response_class": getattr(response, "response_class", "llm"),
                "response_message": getattr(response, "response_message", None),
                "tool_calls": getattr(response, "tool_calls", None),
                "finished": getattr(response, "finished", True),
                "error": getattr(response, "error", None),
                "status_code": getattr(response, "status_code", 200),
            }
            self.checkpoint.mark_done(
                getattr(syscall, "request_id", ""), resp_dict,
                prompt_tokens=prompt_tokens, completion_tokens=completion_tokens,
                total_tokens=total_tokens, attempts=retries + 1,
            )

        record = {
            "request_id": getattr(syscall, "request_id", ""),
            "agent_name": getattr(syscall, "agent_name", ""),
            "priority": getattr(syscall, "priority", None),
            "deadline": deadline,
            "budget_group": getattr(syscall, "budget_group", "default"),
            "created_time": created,
            "dispatch_time": dispatch_time,
            "start_time": syscall.get_start_time(),
            "end_time": syscall.get_end_time(),
            "wait_time": max(dispatch_time - created, 0.0),
            "turnaround_time": max(syscall.get_end_time() - created, 0.0),
            "deadline_missed": bool(deadline is not None and syscall.get_end_time() > deadline),
            "status_code": getattr(response, "status_code", None),
            "error": getattr(response, "error", None),
            "source": source,
            "cached": source == "cache",
            "retries": retries,
            "prompt_tokens": int(prompt_tokens or 0),
            "completion_tokens": int(completion_tokens or 0),
            "total_tokens": int(total_tokens or 0),
            "response_message": getattr(response, "response_message", None),
        }
        self._record(record)
        with self._metrics_lock:
            self._counters["completed"] += 1
            if source == "cache":
                self._counters["cache_hits"] += 1

        syscall.event.set()

        with self._cond:
            self._complete_locked(getattr(syscall, "request_id", ""))

    # ------------------------------------------------------------------ #
    # request execution (worker pool)
    # ------------------------------------------------------------------ #
    def _is_retryable(self, response: Optional[LLMResponse]) -> bool:
        if response is None:
            return True
        if getattr(response, "status_code", None) in (408, 429, 502, 503):
            return True
        err = (getattr(response, "error", None) or "").lower()
        return "rate limit" in err or "timeout" in err or "connection error" in err

    def _run_request(self, syscall, slot, estimated_tokens: int) -> None:
        try:
            self._run_request_inner(syscall, slot, estimated_tokens)
        finally:
            with self._cond:
                self._inflight_count = max(self._inflight_count - 1, 0)
                self._cond.notify_all()

    def _run_request_inner(self, syscall, slot, estimated_tokens: int) -> None:
        request_id = getattr(syscall, "request_id", "")
        attempt = 0
        response: Optional[LLMResponse] = None
        while True:
            syscall.set_status("executing")
            syscall.set_start_time(time.time())
            syscall.set_response(None)
            syscall.set_end_time(None)
            if self.checkpoint.enabled:
                self.checkpoint.mark_running(request_id, attempt + 1)
            try:
                self.llm.execute_llm_syscalls([syscall], notify_agents=False)
            except TypeError:
                # Defensive fallback if an adapter without notify_agents is used
                self.llm.execute_llm_syscalls([syscall])
            except Exception as exc:  # pragma: no cover - defensive
                logger.error("LLM execution raised for %s: %s", request_id, exc)
                traceback.print_exc()
                response = LLMResponse(response_message=None, error=str(exc),
                                       finished=True, status_code=500)
                syscall.set_response(response)
            response = syscall.get_response() or response

            if self._is_retryable(response) and attempt < self.max_retries:
                attempt += 1
                syscall.retries = attempt
                with self._metrics_lock:
                    self._counters["retries"] += 1
                    if getattr(response, "status_code", None) == 429:
                        self._counters["rate_limited_429"] += 1
                delay = min(self.retry_base_delay * (2 ** (attempt - 1)), self.retry_max_delay)
                delay *= 1.0 + random.uniform(0.0, self.retry_jitter)
                logger.warning(
                    "Retrying request %s after %s (%s), attempt %d, sleeping %.2fs",
                    request_id, getattr(response, "status_code", None),
                    getattr(response, "error", None), attempt, delay,
                )
                time.sleep(delay)
                continue
            break

        # token accounting
        usage = getattr(syscall, "_usage", None)
        prompt_tokens = completion_tokens = total_tokens = 0
        if isinstance(usage, dict):
            prompt_tokens = int(usage.get("prompt_tokens") or 0)
            completion_tokens = int(usage.get("completion_tokens") or 0)
            total_tokens = int(usage.get("total_tokens") or 0)
        elif usage is not None:
            prompt_tokens = int(getattr(usage, "prompt_tokens", 0) or 0)
            completion_tokens = int(getattr(usage, "completion_tokens", 0) or 0)
            total_tokens = int(getattr(usage, "total_tokens", 0) or 0)
        if total_tokens <= 0:
            try:
                total_tokens = self._estimate_tokens(syscall) + max(
                    len(str(getattr(response, "response_message", "") or "")) // 4, 1
                )
            except Exception:
                total_tokens = estimated_tokens
            prompt_tokens = prompt_tokens or max(total_tokens - completion_tokens, 1)

        self.rate_limiter.complete(slot, total_tokens)
        self._consume_budget(getattr(syscall, "budget_group", "default"), total_tokens)

        success = response is not None and getattr(response, "status_code", 200) == 200 \
            and not getattr(response, "error", None)
        if response is None:
            response = LLMResponse(response_message=None, error="Empty response",
                                   finished=True, status_code=500)
        if response is not None:
            syscall.set_response(response)

        if success and self.cache.enabled:
            try:
                resp_dict = {
                    "response_class": getattr(response, "response_class", "llm"),
                    "response_message": getattr(response, "response_message", None),
                    "tool_calls": getattr(response, "tool_calls", None),
                    "finished": getattr(response, "finished", True),
                    "error": getattr(response, "error", None),
                    "status_code": getattr(response, "status_code", 200),
                }
                self.cache.put(canonical_request_key(syscall.query), resp_dict,
                               total_tokens=total_tokens, prompt_tokens=prompt_tokens,
                               completion_tokens=completion_tokens)
            except Exception as exc:
                logger.debug("Cache put failed: %s", exc)

        self._finalize(syscall, response, source="llm",
                       prompt_tokens=prompt_tokens, completion_tokens=completion_tokens,
                       total_tokens=total_tokens, retries=attempt)

    # ------------------------------------------------------------------ #
    # processing loops
    # ------------------------------------------------------------------ #
    def _blocking_get(self, kind: str):
        getter = {
            "llm": self.get_llm_syscall,
            "memory": self.get_memory_syscall,
            "storage": self.get_storage_syscall,
            "tool": self.get_tool_syscall,
        }[kind]
        return _common_blocking_get(self._queues.get(kind), getter)

    def _accept_loop(self) -> None:
        while self.active:
            try:
                syscall = self._blocking_get("llm")
            except Exception as exc:  # pragma: no cover - defensive
                if self.active:
                    logger.error("LLM accept loop error: %s", exc)
                continue
            if syscall is None:
                continue
            try:
                self._accept_syscall(syscall)
            except Exception as exc:  # pragma: no cover - defensive
                logger.error("Failed to accept syscall: %s\n%s", exc, traceback.format_exc())
                try:
                    syscall.set_status("done")
                    syscall.set_response(LLMResponse(
                        response_message=None, error=f"Scheduler accept error: {exc}",
                        finished=True, status_code=500))
                    syscall.event.set()
                except Exception:
                    pass

    def _dispatch_loop(self) -> None:
        while self.active:
            chosen = None
            budget_wait = None
            with self._cond:
                # Respect the concurrency cap at dispatch time (not just in the
                # thread pool queue) so newly arrived high-priority requests can
                # overtake lower-priority ones still waiting in the ready heap.
                if self._inflight_count >= self.max_concurrent_requests:
                    self._cond.wait()      # woken by worker completion / stop
                    continue
                if not self._ready:
                    self._cond.wait()      # woken by accept / completion / stop
                    continue
                chosen, budget_wait = self._select_ready_locked()
                if chosen is None:
                    self._cond.wait(timeout=budget_wait if budget_wait else 0.05)
                    continue
                syscall = chosen[2]

                # response dedup cache (instant, does not consume rate limit)
                cache_key = None
                if self.cache.enabled:
                    cache_key = canonical_request_key(syscall.query)
                    first_check = not getattr(syscall, "_cache_checked", False)
                    cached = self.cache.get(cache_key, count_miss=first_check)
                    syscall._cache_checked = True
                    if cached is not None:
                        try:
                            resp = LLMResponse(**cached)
                            self._finalize(syscall, resp, source="cache",
                                           total_tokens=int(cached.get("total_tokens", 0) or 0),
                                           retries=0)
                            continue
                        except Exception:
                            pass

                # proactive rate limit: if throttled, put the request back and retry
                est = self._estimate_tokens(syscall)
                allowed, wait, slot = self.rate_limiter.reserve(est)
                if not allowed:
                    heapq.heappush(self._ready, chosen)
                    self._cond.wait(timeout=max(wait, 0.01))
                    continue

                syscall.dispatch_time = time.time()
                syscall._cache_key = cache_key
                self._inflight_count += 1

            if self._pool is not None:
                try:
                    self._pool.submit(self._run_request, syscall, slot, est)
                except Exception:
                    with self._cond:
                        self._inflight_count = max(self._inflight_count - 1, 0)
                        self._cond.notify_all()
                    raise

    def _execute_other_syscall(self, syscall, executor, syscall_type: str) -> None:
        try:
            syscall.set_status("executing")
            self._log(f"{syscall.agent_name} is executing {syscall_type} syscall.\n", "executing")
            syscall.set_start_time(time.time())
            response = executor(syscall)
            syscall.set_response(response)
            syscall.event.set()
            syscall.set_status("done")
            syscall.set_end_time(time.time())
        except Exception as exc:
            logger.error("Error executing %s syscall: %s", syscall_type, exc)
            traceback.print_exc()

    def _other_loop(self, kind: str, executor, syscall_type: str) -> None:
        while self.active:
            try:
                syscall = self._blocking_get(kind)
            except Exception:
                if self.active:
                    traceback.print_exc()
                continue
            if syscall is None:
                continue
            self._execute_other_syscall(syscall, executor, syscall_type)

    # BaseScheduler abstract methods
    def process_llm_requests(self) -> None:  # pragma: no cover - threads start directly
        self._accept_loop()

    def process_memory_requests(self) -> None:
        self._other_loop("memory", self.memory_manager.address_request, "Memory")

    def process_storage_requests(self) -> None:
        self._other_loop("storage", self.storage_manager.address_request, "Storage")

    def process_tool_requests(self) -> None:
        self._other_loop("tool", self.tool_manager.address_request, "Tool")

    # ------------------------------------------------------------------ #
    # lifecycle
    # ------------------------------------------------------------------ #
    def start(self) -> None:
        if self.active:
            return
        self.active = True
        self._run_started_at = time.time()
        self._pool = concurrent.futures.ThreadPoolExecutor(
            max_workers=self.max_concurrent_requests, thread_name_prefix="AIOSWorker"
        )
        thread_specs = [
            ("accept_llm_requests", self._accept_loop),
            ("dispatch_llm_requests", self._dispatch_loop),
            ("process_memory_requests", self.process_memory_requests),
            ("process_storage_requests", self.process_storage_requests),
            ("process_tool_requests", self.process_tool_requests),
        ]
        for name, fn in thread_specs:
            t = threading.Thread(target=fn, name=name, daemon=True)
            self.processing_threads[name] = t
            self._threads.append(t)
            t.start()

    def stop(self) -> None:
        self.active = False
        with self._cond:
            self._cond.notify_all()
        # wake threads blocked in event-driven queue.get()
        for q in self._queues.values():
            wake_queue(q)
        if self._pool is not None:
            try:
                self._pool.shutdown(wait=True)
            finally:
                self._pool = None
        for t in list(self._threads):
            t.join(timeout=2.0)
        self._threads.clear()
        self.processing_threads.clear()
        for q in self._queues.values():
            cleanup_sentinels(q)
        try:
            self.checkpoint.close()
        except Exception:
            pass
        try:
            self.cache.close()
        except Exception:
            pass

    # ------------------------------------------------------------------ #
    # reporting
    # ------------------------------------------------------------------ #
    def summary(self) -> Dict[str, Any]:
        with self._metrics_lock:
            records = list(self._records)
            counters = dict(self._counters)
        n = len(records)
        waits = sorted(r["wait_time"] for r in records)
        turns = sorted(r["turnaround_time"] for r in records)
        missed = sum(1 for r in records if r.get("deadline_missed"))
        total_tokens = sum(r.get("total_tokens", 0) for r in records)
        elapsed = None
        if records and self._run_started_at:
            elapsed = max(max(r["end_time"] for r in records) - self._run_started_at, 1e-6)
        p95 = waits[int(0.95 * (n - 1))] if n else 0.0
        avg_wait = (sum(waits) / n) if n else 0.0
        avg_turn = (sum(turns) / n) if n else 0.0
        return {
            "requests_completed": n,
            "counters": counters,
            "avg_wait_time": avg_wait,
            "p95_wait_time": p95,
            "avg_turnaround_time": avg_turn,
            "deadline_miss_rate": (missed / n) if n else 0.0,
            "deadline_misses": missed,
            "total_tokens": total_tokens,
            "throughput_rps": (n / elapsed) if elapsed else 0.0,
            "elapsed": elapsed,
            "rate_limiter": self.rate_limiter.snapshot(),
            "cache": self.cache.snapshot(),
            "checkpoint_progress": self.checkpoint.progress(),
        }

    def get_records(self) -> List[Dict[str, Any]]:
        with self._metrics_lock:
            return list(self._records)
