from __future__ import annotations

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
AGENTOS = os.path.dirname(HERE)
PYTHON = os.path.join(AGENTOS, ".venv", "Scripts", "python.exe")
RUNNER = os.path.join(HERE, "run_benchmark.py")
MOCK = os.path.join(HERE, "mock_llm_server.py")
BASELINE = os.path.join(AGENTOS, "AIOS-baseline")
ENHANCED = os.path.join(AGENTOS, "AIOS-enhanced")

def http_get(url):
    try:
        with urllib.request.urlopen(url, timeout=3) as r:
            return json.loads(r.read().decode())
    except Exception:
        return None

def http_post(url):
    try:
        req = urllib.request.Request(url, data=b"{}", method="POST",
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=3) as r:
            return json.loads(r.read().decode())
    except Exception:
        return None

def start_mock(port, rpm, window, latency):
    proc = subprocess.Popen(
        [PYTHON, MOCK, "--port", str(port), "--rpm", str(rpm),
         "--window", str(window), "--latency", str(latency)],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    base = f"http://127.0.0.1:{port}"
    for _ in range(50):
        if http_get(f"{base}/stats") is not None:
            return proc, base
        time.sleep(0.1)
    proc.kill()
    raise RuntimeError("mock server failed to start")

def run_one(kernel_dir, extra_args, out_path, timeout=300):
    cmd = [PYTHON, RUNNER, "--kernel-dir", kernel_dir, "--out", out_path] + extra_args
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        return None, {"timeout": True, "stderr": (exc.stderr or "")[-2000:]}
    if not os.path.exists(out_path):
        return None, {"returncode": proc.returncode,
                      "stdout": (proc.stdout or "")[-2000:],
                      "stderr": (proc.stderr or "")[-3000:]}
    with open(out_path, encoding="utf-8") as fh:
        data = json.load(fh)
    return data, {"returncode": proc.returncode, "stderr_tail": (proc.stderr or "")[-800:]}

def checkpoint_counts(db_path):
    if not os.path.exists(db_path):
        return {"total": 0, "done": 0}
    try:
        conn = sqlite3.connect(db_path)
        rows = conn.execute("SELECT status, COUNT(*) FROM request_checkpoint GROUP BY status").fetchall()
        conn.close()
        counts = {s: n for s, n in rows}
        counts["total"] = sum(counts.values())
        return counts
    except Exception:
        return {"total": 0, "done": 0}

def mock_stats_delta(before, after):
    if not before or not after:
        return {}
    return {k: after.get(k, 0) - before.get(k, 0) for k in ("requests", "ok", "rate_limited")}

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--suite", choices=["mock", "real", "scalability", "all"], default="all")
    p.add_argument("--port", type=int, default=8765)
    p.add_argument("--tasks", type=int, default=8)
    p.add_argument("--rpm", type=int, default=12)
    p.add_argument("--window", type=float, default=2.0)
    p.add_argument("--latency", type=float, default=0.3)
    p.add_argument("--max-concurrent", type=int, default=4)
    p.add_argument("--crash-after", type=int, default=6)
    p.add_argument("--tag", default="")
    args = p.parse_args()

    run_id = time.strftime("%Y%m%d-%H%M%S") + (f"-{args.tag}" if args.tag else "")
    out_dir = os.path.join(HERE, "results", run_id)
    os.makedirs(out_dir, exist_ok=True)
    results = {"run_id": run_id, "config": vars(args), "mock": {}, "real": {}, "crash": {}}

    if args.suite in ("mock", "scalability", "all"):
        mock_proc, mock_base = start_mock(args.port, args.rpm, args.window, args.latency)
        try:
            # ---------- single-run A/B ----------
            for kernel_name, kdir in (("baseline", BASELINE), ("enhanced", ENHANCED)):
                state_dir = os.path.join(out_dir, f"mock_{kernel_name}_state")
                if os.path.exists(state_dir):
                    shutil.rmtree(state_dir)
                http_post(f"{mock_base}/reset")
                extra = [
                    "--mode", "mock", "--mock-url", f"{mock_base}/v1",
                    "--tasks", str(args.tasks),
                    "--state-dir", state_dir,
                    "--out", os.path.join(out_dir, f"mock_{kernel_name}.json"),
                    "--max-concurrent", str(args.max_concurrent),
                    "--rpm", str(args.rpm), "--window", str(args.window),
                ]
                data, meta = run_one(kdir, extra, os.path.join(out_dir, f"mock_{kernel_name}.json"))
                stats = http_get(f"{mock_base}/stats")
                results["mock"][kernel_name] = {
                    "summary": data["summary"] if data else None,
                    "mock_stats": stats,
                    "process": meta,
                }

            # ---------- crash recovery A/B ----------
            for kernel_name, kdir in (("baseline", BASELINE), ("enhanced", ENHANCED)):
                state_dir = os.path.join(out_dir, f"crash_{kernel_name}_state")
                if os.path.exists(state_dir):
                    shutil.rmtree(state_dir)
                http_post(f"{mock_base}/reset")
                extra1 = [
                    "--mode", "mock", "--mock-url", f"{mock_base}/v1",
                    "--tasks", str(args.tasks), "--phase", "crash1",
                    "--crash-after", str(args.crash_after),
                    "--state-dir", state_dir,
                    "--out", os.path.join(out_dir, f"crash1_{kernel_name}.json"),
                    "--max-concurrent", str(args.max_concurrent),
                    "--rpm", str(args.rpm), "--window", str(args.window),
                ]
                _, meta1 = run_one(kdir, extra1, os.path.join(out_dir, f"crash1_{kernel_name}.json"), timeout=180)
                stats_after_crash = http_get(f"{mock_base}/stats")
                cp_db = os.path.join(state_dir, "checkpoint.db")
                cp_before = checkpoint_counts(cp_db)

                http_post(f"{mock_base}/reset")
                extra2 = [
                    "--mode", "mock", "--mock-url", f"{mock_base}/v1",
                    "--tasks", str(args.tasks), "--phase", "crash2",
                    "--state-dir", state_dir,
                    "--out", os.path.join(out_dir, f"crash2_{kernel_name}.json"),
                    "--max-concurrent", str(args.max_concurrent),
                    "--rpm", str(args.rpm), "--window", str(args.window),
                ]
                data2, meta2 = run_one(kdir, extra2, os.path.join(out_dir, f"crash2_{kernel_name}.json"))
                stats_phase2 = http_get(f"{mock_base}/stats")

                # Wait for crash marker if present
                marker = None
                marker_path = os.path.join(state_dir, "crash_marker.json")
                if os.path.exists(marker_path):
                    with open(marker_path, encoding="utf-8") as fh:
                        marker = json.load(fh)

                total = data2["summary"]["total_requests"] if data2 else None
                done_at_crash = None
                if kernel_name == "enhanced":
                    done_at_crash = cp_before.get("done", 0)
                results["crash"][kernel_name] = {
                    "phase1_marker": marker,
                    "phase1_meta": meta1,
                    "checkpoint_at_crash": cp_before,
                    "cp_done_at_crash": done_at_crash,
                    "total_requests": total,
                    "progress_at_crash": (done_at_crash / total) if (done_at_crash is not None and total) else 0.0,
                    "mock_phase1": stats_after_crash,
                    "mock_phase2": stats_phase2,
                    "phase2_summary": data2["summary"] if data2 else None,
                    "phase2_meta": meta2,
                }
            # ---------- scalability: N tasks = 4 / 8 / 16 ----------
            if args.suite in ("scalability", "all"):
                scal = {}
                for n_tasks in (4, 8, 16):
                    scal[str(n_tasks)] = {}
                    for kernel_name, kdir in (("baseline", BASELINE), ("enhanced", ENHANCED)):
                        state_dir = os.path.join(out_dir, f"scal_{n_tasks}_{kernel_name}_state")
                        if os.path.exists(state_dir):
                            shutil.rmtree(state_dir)
                        http_post(f"{mock_base}/reset")
                        extra = [
                            "--mode", "mock", "--mock-url", f"{mock_base}/v1",
                            "--tasks", str(n_tasks),
                            "--state-dir", state_dir,
                            "--out", os.path.join(out_dir, f"scal_{n_tasks}_{kernel_name}.json"),
                            "--max-concurrent", str(args.max_concurrent),
                            "--rpm", str(args.rpm), "--window", str(args.window),
                        ]
                        data, meta = run_one(kdir, extra, os.path.join(out_dir, f"scal_{n_tasks}_{kernel_name}.json"))
                        scal[str(n_tasks)][kernel_name] = {
                            "summary": data["summary"] if data else None,
                            "process": meta,
                        }
                results["scalability"] = scal
        finally:
            mock_proc.kill()

    if args.suite in ("real", "all"):
        for kernel_name, kdir in (("baseline", BASELINE), ("enhanced", ENHANCED)):
            state_dir = os.path.join(out_dir, f"real_{kernel_name}_state")
            if os.path.exists(state_dir):
                shutil.rmtree(state_dir)
            extra = [
                "--mode", "real", "--tasks", "4",
                "--deadline-scale", "1.4",
                "--state-dir", state_dir,
                "--out", os.path.join(out_dir, f"real_{kernel_name}.json"),
                "--max-concurrent", str(args.max_concurrent),
            ]
            data, meta = run_one(kdir, extra, os.path.join(out_dir, f"real_{kernel_name}.json"), timeout=300)
            results["real"][kernel_name] = {
                "summary": data["summary"] if data else None,
                "process": meta,
            }

    with open(os.path.join(out_dir, "ab_results.json"), "w", encoding="utf-8") as fh:
        json.dump(results, fh, indent=2, ensure_ascii=False, default=str)

    # also copy as latest
    latest = os.path.join(HERE, "results", "latest.json")
    with open(latest, "w", encoding="utf-8") as fh:
        json.dump(results, fh, indent=2, ensure_ascii=False, default=str)

    print_summary(results, out_dir)

def print_summary(results, out_dir):
    def g(d, *keys, default=None):
        cur = d
        for k in keys:
            if cur is None:
                return default
            cur = cur.get(k) if isinstance(cur, dict) else None
        return cur if cur is not None else default

    print(f"\n=== A/B results: {out_dir} ===")
    for suite in ("mock", "real"):
        if not results.get(suite):
            continue
        print(f"\n[{suite}]")
        header = f"{'metric':<28}{'baseline':>14}{'enhanced':>14}"
        print(header)
        b = g(results, suite, "baseline", "summary", default={}) or {}
        e = g(results, suite, "enhanced", "summary", default={}) or {}
        rows = [
            ("success_rate", "success_rate"),
            ("errors_429", "errors_429"),
            ("deadline_miss_rate", "deadline_miss_rate"),
            ("dependency_violations", "dependency_violations"),
            ("avg_elapsed(s)", "avg_elapsed"),
            ("p95_elapsed(s)", "p95_elapsed"),
            ("high_prio_avg_elapsed(s)", "high_priority_avg_elapsed"),
            ("low_prio_avg_elapsed(s)", "low_priority_avg_elapsed"),
            ("high_prio_step1_elapsed(s)", "high_priority_step1_avg_elapsed"),
            ("low_prio_step1_elapsed(s)", "low_priority_step1_avg_elapsed"),
            ("span_seconds", "span_seconds"),
            ("throughput_rps", "throughput_rps"),
        ]
        for label, key in rows:
            bv = b.get(key)
            ev = e.get(key)
            fmt = lambda v: f"{v:.3f}" if isinstance(v, (int, float)) else str(v)
            print(f"{label:<28}{fmt(bv):>14}{fmt(ev):>14}")
        if suite == "mock":
            mb = g(results, "mock", "baseline", "mock_stats", default={}) or {}
            me = g(results, "mock", "enhanced", "mock_stats", default={}) or {}
            print(f"{'mock_ok_calls':<28}{mb.get('ok', '-'):>14}{me.get('ok', '-'):>14}")
            print(f"{'mock_rate_limited':<28}{mb.get('rate_limited', '-'):>14}{me.get('rate_limited', '-'):>14}")
        if e.get("enhanced_summary"):
            es = e["enhanced_summary"]
            print("enhanced extras:", json.dumps({
                "counters": es.get("counters"),
                "cache": es.get("cache"),
                "checkpoint": es.get("checkpoint_progress"),
                "rate_limiter": es.get("rate_limiter"),
            }, ensure_ascii=False))

    if results.get("crash"):
        print("\n[crash recovery]")
        for k in ("baseline", "enhanced"):
            c = results["crash"].get(k, {})
            print(f"  {k}: done_at_crash={c.get('cp_done_at_crash')} "
                  f"progress_at_crash={c.get('progress_at_crash'):.2f} "
                  f"total={c.get('total_requests')} "
                  f"phase2_llm_ok={g(c, 'mock_phase2', 'ok')} "
                  f"phase2_success_rate={g(c, 'phase2_summary', 'success_rate')}")

    if results.get("scalability"):
        print("\n[scalability]")
        print(f"{'tasks':<8}{'kernel':<12}{'success_rate':>14}{'throughput_rps':>16}{'span_s':>10}{'p95_elapsed':>14}{'cache_hits':>12}")
        for n_tasks, entry in results["scalability"].items():
            for k in ("baseline", "enhanced"):
                s = g(entry, k, "summary", default={}) or {}
                cache_hits = g(s, "enhanced_summary", "cache", "hits", default="-")
                print(f"{n_tasks:<8}{k:<12}{s.get('success_rate', 0):>14.3f}"
                      f"{s.get('throughput_rps', 0):>16.3f}{s.get('span_seconds', 0):>10.2f}"
                      f"{s.get('p95_elapsed', 0):>14.3f}{str(cache_hits):>12}")

if __name__ == "__main__":
    main()
