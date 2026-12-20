from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import threading
import time

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--kernel-dir", required=True)
    p.add_argument("--mock-url", default="http://127.0.0.1:8765/v1")
    p.add_argument("--out", required=True)
    args = p.parse_args()

    out_path = os.path.abspath(args.out)
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    kernel_dir = os.path.abspath(args.kernel_dir)
    sys.path.insert(0, kernel_dir)
    os.chdir(kernel_dir)

    from aios.hooks.modules.llm import useCore
    from aios.hooks.modules.scheduler import priority_scheduler_nonblock
    from aios.syscall.syscall import useSysCall
    from aios.scheduler.meta import attach_schedule_meta
    from cerebrum.llm.apis import LLMQuery

    class Dummy:
        def address_request(self, req):
            return None

    def run_once(aging_rate: float):
        llm = useCore(
            llm_configs=[{"name": "mock-model", "backend": "vllm",
                          "hostname": args.mock_url, "api_key": "sk-mock"}],
            log_mode="file", use_context_manager=False,
        )
        params = {
            "llm": llm, "memory_manager": Dummy(), "storage_manager": Dummy(),
            "tool_manager": Dummy(), "log_mode": "file",
            "get_llm_syscall": None, "get_memory_syscall": None,
            "get_storage_syscall": None, "get_tool_syscall": None,
        }
        sched = priority_scheduler_nonblock(
            params, strategy="priority", aging_rate=aging_rate,
            max_concurrent_requests=1, checkpoint_enabled=False, cache_enabled=False,
        )
        state_dir = os.path.join(os.path.dirname(out_path), f"fairness_state_{int(aging_rate)}")
        if os.path.exists(state_dir):
            shutil.rmtree(state_dir)
        sched.start()
        execute_request, *_ = useSysCall()
        order = []
        lock = threading.Lock()

        def submit(agent, text, priority, rid):
            q = LLMQuery(messages=[{"role": "user", "content": text}],
                         max_new_tokens=8, temperature=0.0)
            attach_schedule_meta(q, priority=priority, request_id=rid)
            t0 = time.time()
            res = execute_request(agent, q)
            elapsed = time.time() - t0
            with lock:
                order.append((rid, elapsed, time.time()))
            resp = res["response"]
            return bool(resp is not None and getattr(resp, "status_code", None) == 200
                        and not getattr(resp, "error", None))

        blocker = threading.Thread(target=submit, args=("blk", "blocker", 10, "fair-blocker"))
        blocker.start()
        time.sleep(0.02)

        low_result = {}

        def low_job():
            ok = submit("low", "low priority starvation victim", 1, "fair-low")
            low_result["ok"] = ok

        tl = threading.Thread(target=low_job)
        tl.start()
        time.sleep(0.01)
        highs = []
        for i in range(20):
            th = threading.Thread(target=submit, args=(f"h{i}", f"high priority busy work {i}",
                                                       10, f"fair-high-{i}"))
            th.start(); highs.append(th); time.sleep(0.004)
        blocker.join(timeout=30); tl.join(timeout=30)
        for th in highs:
            th.join(timeout=30)
        time.sleep(0.1)
        with lock:
            ordered = sorted(order, key=lambda x: x[2])
            ids = [r[0] for r in ordered]
            low_entry = next((r for r in ordered if r[0] == "fair-low"), None)
            low_elapsed = low_entry[1] if low_entry else None
            completed_before_low = ids.index("fair-low") if "fair-low" in ids else len(ids)
        sched.stop()
        return {
            "aging_rate": aging_rate,
            "low_elapsed": low_elapsed,
            "completed_before_low": completed_before_low,
            "total_requests": len(ids),
            "all_ok": low_result.get("ok", False) and len(ids) == 22,
        }

    off = run_once(0.0)
    on = run_once(10.0)
    result = {"aging_off": off, "aging_on": on}
    if off["low_elapsed"] and on["low_elapsed"]:
        result["low_elapsed_speedup"] = off["low_elapsed"] / on["low_elapsed"]
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(result, fh, indent=2)
    print(json.dumps(result))
    os._exit(0)

if __name__ == "__main__":
    main()
