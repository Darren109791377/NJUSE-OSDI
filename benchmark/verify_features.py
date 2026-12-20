from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import threading
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
AGENTOS = os.path.dirname(HERE)
PYTHON = os.path.join(AGENTOS, ".venv", "Scripts", "python.exe")
MOCK = os.path.join(HERE, "mock_llm_server.py")
ENHANCED = os.path.join(AGENTOS, "AIOS-enhanced")
OUT_DIR = os.path.join(HERE, "results", "features")

def http_get(url):
    try:
        with urllib.request.urlopen(url, timeout=3) as r:
            return json.loads(r.read().decode())
    except Exception:
        return None

class MockServer:
    def __init__(self, port, rpm=0, window=2.0, latency=0.1):
        self.port = port
        self.base = f"http://127.0.0.1:{port}"
        self.proc = subprocess.Popen(
            [PYTHON, MOCK, "--port", str(port), "--rpm", str(rpm),
             "--window", str(window), "--latency", str(latency)],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        for _ in range(50):
            if http_get(f"{self.base}/stats") is not None:
                return
            time.sleep(0.1)
        self.proc.kill()
        raise RuntimeError("mock server failed to start")

    def stats(self):
        return http_get(f"{self.base}/stats")

    def reset(self):
        req = urllib.request.Request(f"{self.base}/reset", data=b"{}", method="POST")
        urllib.request.urlopen(req, timeout=3).read()

    def stop(self):
        self.proc.kill()

def main():
    os.makedirs(OUT_DIR, exist_ok=True)
    os.chdir(ENHANCED)
    sys.path.insert(0, ENHANCED)

    from aios.hooks.modules.llm import useCore
    from aios.hooks.modules.scheduler import priority_scheduler_nonblock
    from aios.syscall.syscall import useSysCall
    from aios.scheduler.meta import attach_schedule_meta
    from cerebrum.llm.apis import LLMQuery

    class Dummy:
        def address_request(self, req):
            return None

    results = {}
    failures = []

    def check(name, cond, detail):
        results[name] = {"pass": bool(cond), "detail": detail}
        if not cond:
            failures.append(name)
        print(("PASS " if cond else "FAIL ") + name + ": " + json.dumps(detail, default=str, ensure_ascii=False))

    def make_scheduler(url, state_name, **opts):
        llm = useCore(
            llm_configs=[{"name": "mock-model", "backend": "vllm",
                          "hostname": f"{url}/v1", "api_key": "sk-mock"}],
            log_mode="file", use_context_manager=False,
        )
        params = {
            "llm": llm, "memory_manager": Dummy(), "storage_manager": Dummy(),
            "tool_manager": Dummy(), "log_mode": "file",
            "get_llm_syscall": None, "get_memory_syscall": None,
            "get_storage_syscall": None, "get_tool_syscall": None,
        }
        state_dir = os.path.join(OUT_DIR, state_name)
        if os.path.exists(state_dir):
            shutil.rmtree(state_dir)
        os.makedirs(state_dir, exist_ok=True)
        base_opts = dict(
            checkpoint_path=os.path.join(state_dir, "cp.db"),
            cache_path=os.path.join(state_dir, "cache.db"),
            metrics_path=os.path.join(state_dir, "metrics.jsonl"),
            max_retries=5, retry_base_delay=0.5, retry_jitter=0.2,
        )
        base_opts.update(opts)
        sched = priority_scheduler_nonblock(params, **base_opts)
        return sched

    def submit(execute_request, agent, text, **meta):
        q = LLMQuery(messages=[{"role": "user", "content": text}],
                     max_new_tokens=16, temperature=0.0)
        attach_schedule_meta(q, **meta)
        return execute_request(agent, q)

    # ---------------------------------------------------------------- 1. priority order
    mock = MockServer(8771, rpm=0, latency=0.4)
    try:
        sched = make_scheduler(mock.base, "priority", max_concurrent_requests=1,
                               strategy="priority", checkpoint_enabled=False, cache_enabled=False)
        sched.start()
        execute_request, *_ = useSysCall()

        def job(agent, prio):
            submit(execute_request, agent, f"priority test {agent} {prio}", priority=prio,
                   request_id=f"prio-{agent}")

        threads = []
        for i, prio in enumerate([1, 9, 3, 8, 2, 10]):
            th = threading.Thread(target=job, args=(f"a{i}", prio))
            th.start(); threads.append(th); time.sleep(0.02)
        for th in threads:
            th.join(timeout=20)
        time.sleep(0.2)
        recs = sched.get_records()
        # dispatch order from scheduler records (sorted by dispatch_time)
        recs_sorted = sorted(recs, key=lambda r: r["dispatch_time"])
        dispatch_prios = [r["priority"] for r in recs_sorted]
        # first (prio 1) was dispatched on arrival; the rest queued and must be
        # served highest-priority-first: 10, 9, 8, 3, 2
        ok = dispatch_prios == [1, 10, 9, 8, 3, 2]
        check("priority_order", ok, {"dispatch_priority_order": dispatch_prios,
                                     "expected": [1, 10, 9, 8, 3, 2]})
        high = [r["wait_time"] for r in recs if r["priority"] >= 8]
        low = [r["wait_time"] for r in recs if r["priority"] in (2, 3)]
        check("priority_wait", (max(high) < min(low)) if high and low else False,
              {"high_max_wait": max(high) if high else None,
               "low_min_wait": min(low) if low else None})
        sched.stop()
    finally:
        mock.stop()

    # ---------------------------------------------------------------- 2. EDF order
    mock = MockServer(8772, rpm=0, latency=0.4)
    try:
        sched = make_scheduler(mock.base, "edf", max_concurrent_requests=1,
                               strategy="edf", checkpoint_enabled=False, cache_enabled=False)
        sched.start()
        execute_request, *_ = useSysCall()
        now = time.time()
        # A blocker occupies the single slot while all EDF requests queue up.
        blocker = threading.Thread(target=submit, args=(execute_request, "blocker", "edf blocker"),
                                   kwargs=dict(priority=5, deadline=now + 100,
                                               request_id="edf-blocker"))
        blocker.start()
        time.sleep(0.05)
        specs = [("d1", now + 9), ("d2", now + 3), ("d3", now + 7), ("d4", now + 1)]
        threads = []
        for name, dl in specs:
            th = threading.Thread(target=submit, args=(execute_request, name, f"edf {name}"),
                                  kwargs=dict(priority=5, deadline=dl, request_id=f"edf-{name}"))
            th.start(); threads.append(th); time.sleep(0.02)
        blocker.join(timeout=20)
        for th in threads:
            th.join(timeout=20)
        time.sleep(0.2)
        recs = sched.get_records()
        recs_sorted = sorted(recs, key=lambda r: r["dispatch_time"])
        dispatch_ids = [r["request_id"] for r in recs_sorted]
        expected = ["edf-blocker", "edf-d4", "edf-d2", "edf-d3", "edf-d1"]
        check("edf_order", dispatch_ids == expected, {"dispatch": dispatch_ids, "expected": expected})
        sched.stop()
    finally:
        mock.stop()

    # ---------------------------------------------------------------- 3. dependency (dependent arrives first)
    mock = MockServer(8773, rpm=0, latency=0.15)
    try:
        sched = make_scheduler(mock.base, "dep", max_concurrent_requests=4,
                               checkpoint_enabled=False, cache_enabled=False)
        sched.start()
        execute_request, *_ = useSysCall()
        times = {}
        t_b = threading.Thread(target=lambda: (submit(
            execute_request, "depB", "dependency child", priority=9,
            request_id="dep-b", depends_on=["dep-a"]), times.__setitem__("b_end", time.time())))
        t_b.start()
        time.sleep(0.4)
        done_early = not t_b.is_alive()
        t_a = threading.Thread(target=lambda: (submit(
            execute_request, "depA", "dependency parent", priority=1,
            request_id="dep-a"), times.__setitem__("a_end", time.time())))
        t_a.start()
        t_a.join(timeout=10); t_b.join(timeout=10)
        time.sleep(0.2)
        check("dependency_waits_for_parent",
              (not done_early) and times.get("b_end", 0) >= times.get("a_end", 1e18),
              {"child_finished_early": done_early, "delta_end": times.get("b_end", 0) - times.get("a_end", 0)})
        sched.stop()
    finally:
        mock.stop()

    # ---------------------------------------------------------------- 4. cache hits
    mock = MockServer(8774, rpm=0, latency=0.1)
    try:
        sched = make_scheduler(mock.base, "cache", max_concurrent_requests=2,
                               checkpoint_enabled=False, cache_enabled=True)
        sched.start()
        execute_request, *_ = useSysCall()
        submit(execute_request, "c1", "cache question one", priority=5, request_id="cache-1")
        before = mock.stats()["ok"]
        submit(execute_request, "c2", "cache question one", priority=5, request_id="cache-2")
        after = mock.stats()["ok"]
        time.sleep(0.2)
        summary = sched.summary()
        check("cache_hit_skips_llm",
              after == before and summary["cache"]["hits"] == 1,
              {"mock_ok_before": before, "mock_ok_after": after,
               "cache": summary["cache"]})
        sched.stop()
    finally:
        mock.stop()

    # ---------------------------------------------------------------- 5. 429 retry with backoff
    mock = MockServer(8775, rpm=2, window=0.8, latency=0.05)
    try:
        sched = make_scheduler(mock.base, "retry", max_concurrent_requests=8,
                               rpm_limit=None, max_retries=6, retry_base_delay=0.3,
                               checkpoint_enabled=False, cache_enabled=False)
        sched.start()
        execute_request, *_ = useSysCall()
        ok_count = [0]
        errors = []
        lock = threading.Lock()

        def burst(i):
            try:
                r = submit(execute_request, f"r{i}", f"retry test {i}", priority=5,
                           request_id=f"retry-{i}")
                resp = r["response"]
                if getattr(resp, "status_code", None) == 200 and not getattr(resp, "error", None):
                    with lock:
                        ok_count[0] += 1
            except Exception as exc:
                with lock:
                    errors.append(str(exc))

        threads = [threading.Thread(target=burst, args=(i,)) for i in range(8)]
        for th in threads:
            th.start()
        for th in threads:
            th.join(timeout=30)
        time.sleep(0.2)
        summ = sched.summary()
        ctr = summ["counters"]
        check("rate_limit_retry_all_succeed",
              ok_count[0] == 8 and (ctr["retries"] > 0 or ctr["rate_limited_429"] > 0),
              {"ok": ok_count[0], "errors": errors, "counters": ctr,
               "mock": mock.stats()})
        sched.stop()
    finally:
        mock.stop()

    # ---------------------------------------------------------------- 6. budget deferral
    mock = MockServer(8776, rpm=0, latency=0.05)
    try:
        sched = make_scheduler(
            mock.base, "budget", max_concurrent_requests=1,
            checkpoint_enabled=False, cache_enabled=False,
            budget_groups={"g": {"token_budget": 30, "window_seconds": 0.8}},
        )
        sched.start()
        execute_request, *_ = useSysCall()
        ok_count = [0]
        lock = threading.Lock()

        def bjob(i):
            r = submit(execute_request, f"b{i}", f"budget test request {i}", priority=5,
                       budget_group="g", request_id=f"budget-{i}")
            resp = r["response"]
            if getattr(resp, "status_code", None) == 200 and not getattr(resp, "error", None):
                with lock:
                    ok_count[0] += 1

        t0 = time.time()
        threads = [threading.Thread(target=bjob, args=(i,)) for i in range(6)]
        for th in threads:
            th.start()
        for th in threads:
            th.join(timeout=30)
        elapsed = time.time() - t0
        time.sleep(0.2)
        ctr = sched.summary()["counters"]
        check("budget_defers_then_completes",
              ok_count[0] == 6 and ctr["budget_deferrals"] > 0 and elapsed > 0.8,
              {"ok": ok_count[0], "budget_deferrals": ctr["budget_deferrals"],
               "elapsed": elapsed})
        sched.stop()
    finally:
        mock.stop()

    # ---------------------------------------------------------------- 7. RR: bug fix + genuine round robin
    mock = MockServer(8777, rpm=0, latency=0.3)
    try:
        from aios.hooks.modules.scheduler import rr_scheduler_nonblock
        llm = useCore(
            llm_configs=[{"name": "mock-model", "backend": "vllm",
                          "hostname": f"{mock.base}/v1", "api_key": "sk-mock"}],
            log_mode="file", use_context_manager=False,
        )
        rr = rr_scheduler_nonblock(
            llm=llm, memory_manager=Dummy(), storage_manager=Dummy(), tool_manager=Dummy(),
            log_mode="file", get_llm_syscall=None, get_memory_syscall=None,
            get_storage_syscall=None, get_tool_syscall=None,
        )
        rr.start()
        execute_request, *_ = useSysCall()
        recs = {}
        lock = threading.Lock()

        def rr_job(agent, idx):
            r = submit(execute_request, agent, f"rr test {agent} {idx}", priority=5,
                       request_id=f"rr-{agent}-{idx}")
            resp = r["response"]
            ok = getattr(resp, "status_code", None) == 200 and not getattr(resp, "error", None)
            with lock:
                recs[f"{agent}{idx}"] = (time.time(), ok)

        blocker_th = threading.Thread(target=rr_job, args=("Z", 0))
        blocker_th.start()
        time.sleep(0.05)
        threads = []
        for i in range(3):
            for ag in ("A", "B"):
                th = threading.Thread(target=rr_job, args=(ag, i))
                th.start(); threads.append(th); time.sleep(0.01)
        blocker_th.join(timeout=20)
        for th in threads:
            th.join(timeout=20)
        ok_all = all(ok for _, ok in recs.values()) and len(recs) == 7
        ends = sorted((t, key) for key, (t, ok) in recs.items())
        waves = []
        for t, key in ends:
            if not waves or t - waves[-1][0] > 0.12:
                waves.append([t, [key]])
            else:
                waves[-1][1].append(key)
        per_agent_wave = all(len({k[0] for k in keys}) == len(keys) for _, keys in waves)
        check("rr_round_robin_and_bugfix",
              ok_all and per_agent_wave and len(waves) >= 4,
              {"ok_all": ok_all, "waves": [[k for k in keys] for _, keys in waves],
               "per_agent_one_per_wave": per_agent_wave})
        rr.stop()
    finally:
        mock.stop()

    # ---------------------------------------------------------------- 8. fairness aging (anti-starvation)
    mock = MockServer(8778, rpm=0, latency=0.1)
    try:
        def run_starvation(aging_rate):
            sched = make_scheduler(mock.base, f"aging_{int(aging_rate)}",
                                   max_concurrent_requests=1, strategy="priority",
                                   aging_rate=aging_rate,
                                   checkpoint_enabled=False, cache_enabled=False)
            sched.start()
            execute_request, *_ = useSysCall()
            # Occupy the single slot, then flood with high-priority work while
            # one low-priority request waits.
            blocker = threading.Thread(target=submit, args=(execute_request, "blk", "starvation blocker"),
                                       kwargs=dict(priority=10, request_id="fair-blocker"))
            blocker.start()
            time.sleep(0.02)
            low_elapsed = [None]

            def low_job():
                t0 = time.time()
                submit(execute_request, "low", "low priority starvation victim", priority=1,
                       request_id="fair-low")
                low_elapsed[0] = time.time() - t0

            tl = threading.Thread(target=low_job)
            tl.start(); time.sleep(0.01)
            highs = []
            for i in range(20):
                th = threading.Thread(target=submit, args=(execute_request, f"h{i}",
                                                           f"high priority busy work {i}"),
                                      kwargs=dict(priority=10, request_id=f"fair-high-{i}"))
                th.start(); highs.append(th); time.sleep(0.004)
            blocker.join(timeout=30); tl.join(timeout=30)
            for th in highs:
                th.join(timeout=30)
            time.sleep(0.1)
            sched.stop()
            return low_elapsed[0]

        low_no_aging = run_starvation(0.0)
        low_with_aging = run_starvation(10.0)
        check("fairness_aging_prevents_starvation",
              low_no_aging is not None and low_with_aging is not None
              and low_with_aging < low_no_aging * 0.75,
              {"low_elapsed_aging_off": low_no_aging, "low_elapsed_aging_on": low_with_aging})
    finally:
        mock.stop()

    # ---------------------------------------------------------------- 9. context snapshot/recover
    try:
        from aios.context.base import BaseContextManager
        cm = BaseContextManager()
        ctx = {"history": [{"role": "user", "content": "hi"}], "step": 3}
        path = cm.gen_snapshot("unit-test-pid", ctx)
        recovered = cm.gen_recover("unit-test-pid")
        cm.gen_snapshot("unit-test-pid", {"step": 4})
        recovered2 = cm.gen_recover("unit-test-pid")
        missing = cm.gen_recover("does-not-exist-pid")
        try:
            os.remove(path)
        except Exception:
            pass
        check("context_snapshot_recover",
              recovered == ctx and recovered2 == {"step": 4} and missing is None,
              {"roundtrip": recovered == ctx, "updated": recovered2, "missing_is_none": missing is None})
    except Exception as exc:
        check("context_snapshot_recover", False, {"error": str(exc)})

    # ---------------------------------------------------------------- 10. enhanced FIFO event-driven stop + sentinel cleanup
    mock = MockServer(8779, rpm=0, latency=0.05)
    try:
        from aios.hooks.modules.scheduler import fifo_scheduler_nonblock
        from aios.hooks.stores.queue import STOP_SENTINEL
        from aios.hooks.stores._global import global_llm_req_queue
        llm = useCore(
            llm_configs=[{"name": "mock-model", "backend": "vllm",
                          "hostname": f"{mock.base}/v1", "api_key": "sk-mock"}],
            log_mode="file", use_context_manager=False,
        )
        fifo = fifo_scheduler_nonblock(
            llm=llm, memory_manager=Dummy(), storage_manager=Dummy(), tool_manager=Dummy(),
            log_mode="file", get_llm_syscall=None, get_memory_syscall=None,
            get_storage_syscall=None, get_tool_syscall=None,
        )
        fifo.start()
        execute_request, *_ = useSysCall()
        r = submit(execute_request, "fifo-test", "fifo event driven queue test", priority=5,
                   request_id="fifo-1")
        ok = getattr(r["response"], "status_code", None) == 200 and not getattr(r["response"], "error", None)
        t0 = time.time()
        fifo.stop()
        stop_elapsed = time.time() - t0
        leftover = sum(1 for x in list(global_llm_req_queue.queue) if x is STOP_SENTINEL)
        sched2 = make_scheduler(mock.base, "after_fifo", max_concurrent_requests=2,
                                checkpoint_enabled=False, cache_enabled=False)
        sched2.start()
        r2 = submit(execute_request, "after-fifo", "second scheduler after stop", priority=5,
                    request_id="after-fifo-1")
        ok2 = getattr(r2["response"], "status_code", None) == 200 and not getattr(r2["response"], "error", None)
        time.sleep(0.1)
        sched2.stop()
        check("enhanced_fifo_event_driven_and_sentinel_cleanup",
              ok and ok2 and stop_elapsed < 2.0 and leftover == 0,
              {"fifo_ok": ok, "after_fifo_ok": ok2,
               "stop_elapsed": stop_elapsed, "leftover_sentinels": leftover})
    finally:
        mock.stop()

    with open(os.path.join(OUT_DIR, "feature_results.json"), "w", encoding="utf-8") as fh:
        json.dump(results, fh, indent=2, ensure_ascii=False, default=str)

    print("\nSUMMARY:", "ALL PASS" if not failures else f"FAILED: {failures}")
    sys.exit(0 if not failures else 1)

if __name__ == "__main__":
    main()
