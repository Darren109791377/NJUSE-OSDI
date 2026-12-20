from __future__ import annotations

import argparse
import json
import os
import random
import sys
import threading
import time
import urllib.request
from types import SimpleNamespace

AGENT_TYPES = [
    # (name, priority, budget_group, deadline_seconds, steps)
    ("opinion-monitor", 8, "alerts", 1.6, 2),
    ("stock-alerts", 10, "alerts", 2.0, 3),
    ("rss-digest", 2, "digest", 3.8, 2),
    ("job-refresh", 5, "digest", 2.6, 2),
]

def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--kernel-dir", required=True)
    p.add_argument("--mode", choices=["mock", "real"], default="mock")
    p.add_argument("--mock-url", default="http://127.0.0.1:8765/v1")
    p.add_argument("--model-name", default="mock-model")
    p.add_argument("--tasks", type=int, default=8)
    p.add_argument("--max-tokens", type=int, default=32)
    p.add_argument("--phase", choices=["single", "crash1", "crash2"], default="single")
    p.add_argument("--crash-after", type=int, default=5)
    p.add_argument("--state-dir", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--strategy", default="priority")
    p.add_argument("--max-concurrent", type=int, default=4)
    p.add_argument("--rpm", type=int, default=0, help="0 = no proactive limit (enhanced)")
    p.add_argument("--window", type=float, default=5.0)
    p.add_argument("--max-retries", type=int, default=4)
    p.add_argument("--retry-base-delay", type=float, default=0.4)
    p.add_argument("--cache", action="store_true", default=True)
    p.add_argument("--no-cache", dest="cache", action="store_false")
    p.add_argument("--checkpoint", action="store_true", default=True)
    p.add_argument("--no-checkpoint", dest="checkpoint", action="store_false")
    p.add_argument("--duplicate-ratio", type=int, default=3,
                   help="every Nth task's prompts are shared duplicates (0=off)")
    p.add_argument("--step-gap-threshold", type=float, default=0.15)
    p.add_argument("--deadline-scale", type=float, default=1.0,
                   help="multiply per-agent deadline values (for slower real APIs)")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--max-wait", type=float, default=180.0)
    return p.parse_args()

def attach_meta(query, meta: dict):
    try:
        from aios.scheduler.meta import attach_schedule_meta  # enhanced only
        attach_schedule_meta(query, **meta)
    except Exception:
        object.__setattr__(query, "_schedule_meta", SimpleNamespace(**meta))

def build_workload(args, base_time: float):
    shared_prompts = [
        "Summarize shared bulletin item A: central bank keeps rates steady.",
        "Summarize shared bulletin item B: chipmaker reports record quarterly revenue.",
        "Summarize shared bulletin item C: regional storm delays logistics.",
    ]
    requests_spec = []
    for t in range(args.tasks):
        is_dup = False
        original_task = None
        if (args.duplicate_ratio and t % args.duplicate_ratio == 0
                and (t // args.duplicate_ratio) % 2 == 1):
            # second task of a pair: exact duplicate of the first, same agent
            # type / steps, and its steps depend on the original steps (models
            # "same question asked later"; guarantees a cacheable ordering)
            is_dup = True
            original_task = t - args.duplicate_ratio
        base_t = original_task if original_task is not None else t
        agent, priority, group, deadline_rel, steps = AGENT_TYPES[base_t % len(AGENT_TYPES)]
        deadline = base_time + deadline_rel * max(args.deadline_scale, 0.01)
        shared_idx = (base_t // (args.duplicate_ratio * 2)) % len(shared_prompts) \
            if args.duplicate_ratio else None
        prev_rid = None
        for k in range(1, steps + 1):
            rid = f"task{t:02d}-step{k}"
            if shared_idx is not None and base_t % args.duplicate_ratio == 0:
                prompt = f"{shared_prompts[shared_idx]} (report step {k})"
            else:
                prompt = (f"Task {t:02d} ({agent}) step {k}: process item {t * 7 + k} "
                          f"and reply with a short label.")
            deps = [prev_rid] if prev_rid else []
            if is_dup:
                deps.append(f"task{original_task:02d}-step{k}")
            requests_spec.append({
                "request_id": rid,
                "task": t,
                "step": k,
                "agent": agent,
                "priority": priority,
                "budget_group": group,
                "deadline": deadline,
                "depends_on": deps,
                "prompt": prompt,
                "duplicate": is_dup,
            })
            prev_rid = rid
    return requests_spec

def http_get_json(url: str):
    try:
        with urllib.request.urlopen(url, timeout=3) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception:
        return None

def main():
    args = parse_args()
    kernel_dir = os.path.abspath(args.kernel_dir)
    state_dir = os.path.abspath(args.state_dir)
    out_path = os.path.abspath(args.out)
    os.makedirs(state_dir, exist_ok=True)
    os.makedirs(os.path.dirname(out_path), exist_ok=True)

    # Load API key from agentos/.env for real-API runs
    env_file = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), ".env")
    if os.path.exists(env_file):
        for line in open(env_file, encoding="utf-8"):
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())

    sys.path.insert(0, kernel_dir)
    os.chdir(kernel_dir)

    from aios.hooks.modules.llm import useCore
    from aios.syscall.syscall import useSysCall
    from cerebrum.llm.apis import LLMQuery

    enhanced = os.path.exists(os.path.join(kernel_dir, "aios", "scheduler", "priority_scheduler.py"))

    if args.mode == "mock":
        llm = useCore(
            llm_configs=[{"name": args.model_name, "backend": "vllm",
                          "hostname": args.mock_url, "api_key": "sk-mock"}],
            log_mode="file", use_context_manager=False,
        )
    else:
        llm = useCore(
            llm_configs=[{"name": "deepseek-chat", "backend": "deepseek"}],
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
    checkpoint_path = os.path.join(state_dir, "checkpoint.db")
    cache_path = os.path.join(state_dir, "cache.db")
    metrics_path = os.path.join(state_dir, "enhanced_metrics.jsonl")

    if enhanced:
        from aios.hooks.modules.scheduler import priority_scheduler_nonblock
        budget_groups = {
            "alerts": {"token_budget": 100000, "window_seconds": 60.0},
            "digest": {"token_budget": 100000, "window_seconds": 60.0},
        }
        sched = priority_scheduler_nonblock(
            params,
            strategy=args.strategy,
            max_concurrent_requests=args.max_concurrent,
            rpm_limit=(args.rpm or None),
            rate_window_seconds=args.window,
            max_retries=args.max_retries,
            retry_base_delay=args.retry_base_delay,
            retry_max_delay=10.0,
            retry_jitter=0.3,
            checkpoint_enabled=args.checkpoint,
            checkpoint_path=checkpoint_path,
            cache_enabled=args.cache,
            cache_path=cache_path,
            budget_groups=budget_groups,
            metrics_path=metrics_path,
        )
    else:
        from aios.hooks.modules.scheduler import fifo_scheduler_nonblock
        sched = fifo_scheduler_nonblock(**params)

    sched.start()
    execute_request, *_ = useSysCall()

    base_time = time.time()
    spec = build_workload(args, base_time)
    records = []
    rec_lock = threading.Lock()
    done_event = threading.Event()
    completed_count = [0]

    def run_step(item):
        q = LLMQuery(
            messages=[{"role": "user", "content": item["prompt"]}],
            max_new_tokens=args.max_tokens,
            temperature=0.0,
        )
        attach_meta(q, {
            "priority": item["priority"], "deadline": item["deadline"],
            "depends_on": item["depends_on"], "budget_group": item["budget_group"],
            "request_id": item["request_id"], "label": f"{item['agent']}:t{item['task']}:s{item['step']}",
        })
        submit_time = time.time()
        try:
            res = execute_request(item["agent"], q)
            resp = res["response"]
            end_time = time.time()
            ok = bool(resp is not None and getattr(resp, "status_code", None) == 200
                      and not getattr(resp, "error", None))
            rec = {
                "request_id": item["request_id"], "task": item["task"], "step": item["step"],
                "agent": item["agent"], "priority": item["priority"],
                "budget_group": item["budget_group"], "deadline": item["deadline"],
                "depends_on": item["depends_on"], "submit_time": submit_time,
                "end_time": end_time, "elapsed": end_time - submit_time, "ok": ok,
                "duplicate": item.get("duplicate", False),
                "status_code": getattr(resp, "status_code", None),
                "error": getattr(resp, "error", None),
                "response_message": getattr(resp, "response_message", None),
            }
        except Exception as exc:
            end_time = time.time()
            rec = {
                "request_id": item["request_id"], "task": item["task"], "step": item["step"],
                "agent": item["agent"], "priority": item["priority"],
                "budget_group": item["budget_group"], "deadline": item["deadline"],
                "depends_on": item["depends_on"], "submit_time": submit_time,
                "end_time": end_time, "elapsed": end_time - submit_time, "ok": False,
                "duplicate": item.get("duplicate", False),
                "status_code": None, "error": f"runner exception: {exc}", "response_message": None,
            }
        with rec_lock:
            records.append(rec)
            completed_count[0] += 1
            if args.phase == "crash1" and completed_count[0] >= args.crash_after:
                # simulate hard crash: checkpoint DB already committed per request
                crash_marker = os.path.join(state_dir, "crash_marker.json")
                try:
                    with open(crash_marker, "w", encoding="utf-8") as fh:
                        json.dump({"completed": completed_count[0],
                                   "completed_ids": [r["request_id"] for r in records],
                                   "crash_time": time.time()}, fh, indent=2)
                finally:
                    os._exit(0)
            if completed_count[0] >= len(spec):
                done_event.set()

    # Launch all step threads upfront in order so step2 reaches the queue even
    # before step1 completes -> exercises dependency-triggered scheduling.
    threads = []
    for item in spec:
        th = threading.Thread(target=run_step, args=(item,), daemon=True)
        th.start()
        threads.append(th)
        time.sleep(0.005)

    completed = done_event.wait(timeout=args.max_wait)
    timed_out = not completed
    for th in threads:
        th.join(timeout=2.0)

    # Summarize
    with rec_lock:
        recs = list(records)
    if enhanced:
        try:
            src_map = {r["request_id"]: r.get("source", "llm") for r in sched.get_records()}
            for r in recs:
                r["source"] = src_map.get(r["request_id"], "llm")
        except Exception:
            pass

    def pct(values, q):
        if not values:
            return 0.0
        values = sorted(values)
        idx = min(int(q * (len(values) - 1) + 0.9999), len(values) - 1)
        return values[idx]

    n = len(recs) if not timed_out else len(spec)
    ok_recs = [r for r in recs if r["ok"]]
    successful = len(ok_recs)
    errors_429 = sum(1 for r in recs if r.get("status_code") == 429)
    errors_other = sum(1 for r in recs if not r["ok"] and r.get("status_code") != 429)
    deadline_misses = sum(1 for r in recs if r["end_time"] > r["deadline"])
    elapsed_all = [r["elapsed"] for r in recs]
    # dependency violation: step k completed before step k-1 could have finished
    by_task = {}
    for r in recs:
        by_task.setdefault(r["task"], {})[r["step"]] = r
    dep_violations = 0
    for t, steps in by_task.items():
        for k in range(2, max(steps.keys()) + 1):
            if k in steps and (k - 1) in steps:
                # cache/checkpoint-served steps complete instantly by design
                if steps[k].get("source") in ("cache", "checkpoint"):
                    continue
                gap = steps[k]["end_time"] - steps[k - 1]["end_time"]
                if gap < args.step_gap_threshold:
                    dep_violations += 1

    high = [r["elapsed"] for r in ok_recs if r["priority"] >= 8]
    low = [r["elapsed"] for r in ok_recs if r["priority"] < 8]
    # Priority effect is cleanest on first steps of non-duplicate tasks
    # (no dependency wait / no cache shortcut):
    high_step1 = [r["elapsed"] for r in ok_recs
                  if r["priority"] >= 8 and r["step"] == 1 and not r.get("duplicate")]
    low_step1 = [r["elapsed"] for r in ok_recs
                 if r["priority"] < 8 and r["step"] == 1 and not r.get("duplicate")]
    all_end = [r["end_time"] for r in recs]
    span = (max(all_end) - min(r["submit_time"] for r in recs)) if recs else 0.0

    summary = {
        "kernel": "enhanced" if enhanced else "baseline",
        "mode": args.mode,
        "phase": args.phase,
        "total_requests": len(spec),
        "completed_requests": len(recs),
        "timed_out": timed_out,
        "success_count": successful,
        "success_rate": successful / n if n else 0.0,
        "errors_429": errors_429,
        "errors_other": errors_other,
        "deadline_misses": deadline_misses,
        "deadline_miss_rate": deadline_misses / n if n else 0.0,
        "dependency_violations": dep_violations,
        "avg_elapsed": (sum(elapsed_all) / len(elapsed_all)) if elapsed_all else 0.0,
        "p95_elapsed": pct(elapsed_all, 0.95),
        "high_priority_avg_elapsed": (sum(high) / len(high)) if high else 0.0,
        "low_priority_avg_elapsed": (sum(low) / len(low)) if low else 0.0,
        "high_priority_step1_avg_elapsed": (sum(high_step1) / len(high_step1)) if high_step1 else 0.0,
        "low_priority_step1_avg_elapsed": (sum(low_step1) / len(low_step1)) if low_step1 else 0.0,
        "span_seconds": span,
        "throughput_rps": (successful / span) if span > 0 else 0.0,
        "config": {
            "tasks": args.tasks, "max_concurrent": args.max_concurrent,
            "rpm": args.rpm, "window": args.window, "strategy": args.strategy,
            "retries": args.max_retries, "cache": args.cache,
            "checkpoint": args.checkpoint, "duplicate_ratio": args.duplicate_ratio,
        },
    }

    if enhanced:
        try:
            summary["enhanced_summary"] = sched.summary()
        except Exception as exc:
            summary["enhanced_summary"] = {"error": str(exc)}

    if args.phase == "crash2" and enhanced:
        try:
            summary["checkpoint_progress"] = sched.checkpoint.progress()
        except Exception:
            pass

    try:
        if args.phase != "crash1":
            sched.active = False
            if hasattr(sched, "stop"):
                sched.stop()
    except Exception:
        pass

    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump({"summary": summary, "records": recs}, fh, indent=2, ensure_ascii=False, default=str)
    print(json.dumps(summary, ensure_ascii=False, default=str))

if __name__ == "__main__":
    main()
