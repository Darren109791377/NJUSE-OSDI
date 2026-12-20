from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--kernel-dir", required=True)
    p.add_argument("--mock-url", default="http://127.0.0.1:8765/v1")
    p.add_argument("--out", required=True)
    p.add_argument("--timeout", type=float, default=3.0)
    args = p.parse_args()

    out_path = os.path.abspath(args.out)
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    kernel_dir = os.path.abspath(args.kernel_dir)
    sys.path.insert(0, kernel_dir)
    os.chdir(kernel_dir)

    thread_errors = []

    def hook(hargs):
        thread_errors.append(f"{hargs.exc_type.__name__}: {hargs.exc_value}")

    threading.excepthook = hook

    from aios.hooks.modules.llm import useCore
    from aios.hooks.modules.scheduler import rr_scheduler_nonblock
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

    sched = rr_scheduler_nonblock(
        llm=llm, memory_manager=Dummy(), storage_manager=Dummy(), tool_manager=Dummy(),
        log_mode="file", get_llm_syscall=None, get_memory_syscall=None,
        get_storage_syscall=None, get_tool_syscall=None,
    )
    sched.start()
    execute_request, *_ = useSysCall()
    holder = {}

    def job():
        q = LLMQuery(messages=[{"role": "user", "content": "rr probe request"}],
                     max_new_tokens=8, temperature=0.0)
        t0 = time.time()
        try:
            res = execute_request("rr-probe-agent", q)
            resp = res["response"]
            holder["elapsed"] = time.time() - t0
            holder["ok"] = bool(resp is not None and getattr(resp, "status_code", None) == 200
                                and not getattr(resp, "error", None))
            holder["status_code"] = getattr(resp, "status_code", None)
            holder["error"] = getattr(resp, "error", None)
        except Exception as exc:
            holder["exception"] = f"{type(exc).__name__}: {exc}"

    th = threading.Thread(target=job, daemon=True)
    th.start()
    th.join(timeout=args.timeout)
    timed_out = th.is_alive()
    time.sleep(0.1)
    result = {
        "kernel": "baseline" if "baseline" in kernel_dir else "enhanced",
        "completed": not timed_out and "elapsed" in holder,
        "timed_out": timed_out,
        "ok": holder.get("ok", False),
        "elapsed": holder.get("elapsed"),
        "status_code": holder.get("status_code"),
        "error": holder.get("error"),
        "exception": holder.get("exception"),
        "scheduler_thread_errors": list(thread_errors),
    }
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(result, fh, indent=2)
    print(json.dumps(result))
    os._exit(0)

if __name__ == "__main__":
    main()
