from __future__ import annotations

import argparse
import json
import os
import queue as queue_mod
import sys
import time

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--kernel-dir", required=True)
    p.add_argument("--mock-url", default="http://127.0.0.1:8765/v1")
    p.add_argument("--scheduler", choices=["fifo", "priority", "rr"], default="fifo")
    p.add_argument("--idle", type=float, default=3.0)
    p.add_argument("--out", required=True)
    args = p.parse_args()

    out_path = os.path.abspath(args.out)
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    kernel_dir = os.path.abspath(args.kernel_dir)
    sys.path.insert(0, kernel_dir)
    os.chdir(kernel_dir)

    from aios.hooks.modules.llm import useCore
    from aios.syscall.syscall import useSysCall
    from cerebrum.llm.apis import LLMQuery

    llm = useCore(
        llm_configs=[{"name": "mock-model", "backend": "vllm",
                      "hostname": args.mock_url, "api_key": "sk-mock"}],
        log_mode="file", use_context_manager=False,
    )

    class Dummy:
        def address_request(self, req):
            return None

    params = {
        "llm": llm, "memory_manager": Dummy(), "storage_manager": Dummy(),
        "tool_manager": Dummy(), "log_mode": "file",
        "get_llm_syscall": None, "get_memory_syscall": None,
        "get_storage_syscall": None, "get_tool_syscall": None,
    }
    from aios.hooks.modules import scheduler as sched_hooks
    if args.scheduler == "priority":
        sched = sched_hooks.priority_scheduler_nonblock(
            params, max_concurrent_requests=4, checkpoint_enabled=False,
            cache_enabled=False, metrics_path=None,
        )
    elif args.scheduler == "rr":
        sched = sched_hooks.rr_scheduler_nonblock(**params)
    else:
        sched = sched_hooks.fifo_scheduler_nonblock(**params)

    # instrument queue.Queue.get at class level to count wakeups
    calls = [0]
    orig_get = queue_mod.Queue.get

    def counting_get(self, block=True, timeout=None):
        calls[0] += 1
        return orig_get(self, block=block, timeout=timeout)

    queue_mod.Queue.get = counting_get

    c_start = calls[0]
    sched.start()
    time.sleep(0.5)  # let threads settle / reach their idle waits
    c0 = calls[0]
    cpu0 = time.process_time()
    time.sleep(args.idle)
    cpu1 = time.process_time()
    c1 = calls[0]

    execute_request, *_ = useSysCall()
    q = LLMQuery(messages=[{"role": "user", "content": "probe request after idle"}],
                 max_new_tokens=8, temperature=0.0)
    t0 = time.time()
    res = execute_request("probe-agent", q)
    first_elapsed = time.time() - t0
    resp = res["response"]
    ok = bool(resp is not None and getattr(resp, "status_code", None) == 200
              and not getattr(resp, "error", None))
    time.sleep(0.1)

    t_stop = time.time()
    try:
        sched.stop()
    except Exception:
        pass
    stop_elapsed = time.time() - t_stop

    result = {
        "kernel": "baseline" if "baseline" in kernel_dir else "enhanced",
        "scheduler": args.scheduler,
        "idle_seconds": args.idle,
        "queue_get_calls_total": c1 - c_start,
        "queue_get_calls_idle_window": c1 - c0,
        "idle_cpu_seconds": cpu1 - cpu0,
        "first_request_elapsed": first_elapsed,
        "first_request_ok": ok,
        "stop_elapsed": stop_elapsed,
    }
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(result, fh, indent=2)
    print(json.dumps(result))
    # baseline scheduler threads are non-daemon; exit cleanly without joining them
    os._exit(0)

if __name__ == "__main__":
    main()
