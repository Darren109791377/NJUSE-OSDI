from __future__ import annotations

import logging
import time
import traceback
from queue import Empty, Queue
from typing import Any, List, Optional

from aios.hooks.stores.queue import STOP_SENTINEL

logger = logging.getLogger(__name__)

# --------------------------------------------------------------------------- #
# queue helpers
# --------------------------------------------------------------------------- #
def resolve_queue(getter) -> Optional[Queue]:
    if getter is None:
        return None
    closure = getattr(getter, "__closure__", None)
    if closure:
        for cell in closure:
            try:
                value = cell.cell_contents
            except ValueError:
                continue
            if isinstance(value, Queue):
                return value
    target = getattr(getter, "__self__", None)
    if isinstance(target, Queue):
        return target
    return None

def blocking_get(queue_obj: Optional[Queue], getter) -> Optional[Any]:
    if queue_obj is not None:
        item = queue_obj.get(block=True)
    else:
        try:
            item = getter()
        except Empty:
            return None
    if item is STOP_SENTINEL:
        return None
    return item

def wake_queue(queue_obj: Optional[Queue]) -> None:
    if queue_obj is not None:
        try:
            queue_obj.put(STOP_SENTINEL)
        except Exception:
            pass

def cleanup_sentinels(queue_obj: Optional[Queue]) -> None:
    if queue_obj is None:
        return
    q = queue_obj
    try:
        with q.mutex:
            removed = sum(1 for item in q.queue if item is STOP_SENTINEL)
            if removed:
                # q.queue is a deque
                kept = [item for item in q.queue if item is not STOP_SENTINEL]
                q.queue.clear()
                q.queue.extend(kept)
                q.unfinished_tasks = max(q.unfinished_tasks - removed, 0)
                if q.unfinished_tasks == 0:
                    q.all_tasks_done.notify_all()
                q.not_empty.notify_all()
                q.not_full.notify_all()
    except Exception:
        pass

def drain_nowait(queue_obj: Optional[Queue]) -> List[Any]:
    items: List[Any] = []
    if queue_obj is None:
        return items
    while True:
        try:
            item = queue_obj.get_nowait()
        except Empty:
            break
        if item is STOP_SENTINEL:
            continue
        items.append(item)
    return items

# --------------------------------------------------------------------------- #
# syscall execution (shared by FIFO and RR)
# --------------------------------------------------------------------------- #
def execute_single_syscall(scheduler, syscall: Any, executor, syscall_type: str) -> Optional[Any]:
    try:
        syscall.set_status("executing")
        scheduler.logger.log(
            f"{syscall.agent_name} is executing {syscall_type} syscall.\n", "executing"
        )
        syscall.set_start_time(time.time())
        response = executor(syscall)
        syscall.set_response(response)
        syscall.event.set()
        syscall.set_status("done")
        syscall.set_end_time(time.time())
        scheduler.logger.log(
            f"Completed {syscall_type} syscall for {syscall.agent_name}. "
            f"Thread ID: {syscall.get_pid()}\n",
            "done",
        )
        return response
    except Exception as exc:
        logger.error("Error executing %s syscall: %s", syscall_type, exc)
        traceback.print_exc()
        return None

def execute_batch_syscalls(scheduler, batch: List[Any], executor, syscall_type: str,
                           time_slice: Optional[float] = None) -> None:
    if not batch or not isinstance(batch, (list, tuple)):
        logger.error("execute_batch_syscalls expects a non-empty list, got %r", type(batch))
        return
    start_time = time.time()
    prepared = []
    for syscall in batch:
        try:
            syscall.set_status("executing")
            if time_slice is not None:
                try:
                    syscall.set_time_limit(time_slice)
                except Exception:
                    pass
            syscall.set_start_time(start_time)
            prepared.append(syscall)
        except Exception as exc:
            logger.error(
                "Error preparing syscall %s for batch execution: %s",
                getattr(syscall, "agent_name", "unknown"), exc,
            )
    if not prepared:
        logger.warning("Empty batch after preparation for %s, skipping execution.", syscall_type)
        return
    logger.info("Executing batch of %d %s syscalls.", len(prepared), syscall_type)
    try:
        executor(prepared)
        for syscall in prepared:
            logger.info(
                "Completed batched %s syscall for %s. Thread ID: %s\n",
                syscall_type, syscall.agent_name, syscall.get_pid(),
            )
    except Exception as exc:
        logger.error("Error executing %s syscall batch: %s", syscall_type, exc)
        traceback.print_exc()
