from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
AGENTOS = os.path.dirname(HERE)
PYTHON = os.path.join(AGENTOS, ".venv", "Scripts", "python.exe")
MOCK = os.path.join(HERE, "mock_llm_server.py")
BASELINE = os.path.join(AGENTOS, "AIOS-baseline")
ENHANCED = os.path.join(AGENTOS, "AIOS-enhanced")
OUT_DIR = os.path.join(HERE, "results", "opt_experiments")

def http_get(url):
    try:
        with urllib.request.urlopen(url, timeout=3) as r:
            return json.loads(r.read().decode())
    except Exception:
        return None

def start_mock(port, latency=0.1):
    proc = subprocess.Popen(
        [PYTHON, MOCK, "--port", str(port), "--rpm", "0", "--latency", str(latency)],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    base = f"http://127.0.0.1:{port}"
    for _ in range(50):
        if http_get(f"{base}/stats") is not None:
            return proc, base
        time.sleep(0.1)
    proc.kill()
    raise RuntimeError("mock server failed to start")

def run_probe(script, args_list, out_path, timeout=90):
    cmd = [PYTHON, script] + args_list + ["--out", out_path]
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    if os.path.exists(out_path):
        with open(out_path, encoding="utf-8") as fh:
            return json.load(fh)
    return {"error": "no output", "returncode": proc.returncode,
            "stdout": (proc.stdout or "")[-1000:], "stderr": (proc.stderr or "")[-2000:]}

def count_lines(*paths):
    total = 0
    for p in paths:
        with open(p, encoding="utf-8") as fh:
            total += sum(1 for _ in fh)
    return total

def main():
    os.makedirs(OUT_DIR, exist_ok=True)
    mock_proc, mock_base = start_mock(8781, latency=0.1)
    mock_url = f"{mock_base}/v1"
    try:
        # A. polling / idle CPU / first-request latency
        polling = []
        for kernel_name, kdir, sched in (
            ("baseline", BASELINE, "fifo"),
            ("enhanced", ENHANCED, "fifo"),
            ("enhanced", ENHANCED, "rr"),
            ("enhanced", ENHANCED, "priority"),
        ):
            out = os.path.join(OUT_DIR, f"polling_{kernel_name}_{sched}.json")
            r = run_probe(os.path.join(HERE, "polling_probe.py"),
                          ["--kernel-dir", kdir, "--mock-url", mock_url,
                           "--scheduler", sched, "--idle", "3.0"], out)
            r["_label"] = f"{kernel_name}/{sched}"
            polling.append(r)

        # B. RR bug vs fixed RR
        rr = {}
        for kernel_name, kdir in (("baseline", BASELINE), ("enhanced", ENHANCED)):
            out = os.path.join(OUT_DIR, f"rr_{kernel_name}.json")
            rr[kernel_name] = run_probe(os.path.join(HERE, "rr_probe.py"),
                                        ["--kernel-dir", kdir, "--mock-url", mock_url], out)

        # C. fairness aging
        out = os.path.join(OUT_DIR, "fairness.json")
        fairness = run_probe(os.path.join(HERE, "fairness_probe.py"),
                             ["--kernel-dir", ENHANCED, "--mock-url", mock_url], out)

        # D. code dedup
        base_lines = count_lines(
            os.path.join(BASELINE, "aios", "scheduler", "fifo_scheduler.py"),
            os.path.join(BASELINE, "aios", "scheduler", "rr_scheduler.py"),
        )
        enh_lines = count_lines(
            os.path.join(ENHANCED, "aios", "scheduler", "fifo_scheduler.py"),
            os.path.join(ENHANCED, "aios", "scheduler", "rr_scheduler.py"),
            os.path.join(ENHANCED, "aios", "scheduler", "common.py"),
        )
        dedup = {
            "baseline_fifo_rr_lines": base_lines,
            "enhanced_fifo_rr_common_lines": enh_lines,
            "reduction_pct": round((base_lines - enh_lines) / base_lines * 100, 1) if base_lines else 0,
        }
    finally:
        mock_proc.kill()

    result = {"polling": polling, "rr": rr, "fairness": fairness, "dedup": dedup}
    out_path = os.path.join(HERE, "results", "exp_optimizations.json")
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(result, fh, indent=2, ensure_ascii=False)

    print("\n=== A. Polling elimination (idle 3s) ===")
    print(f"{'kernel/scheduler':<22}{'get calls total':>16}{'calls in idle 3s':>18}"
          f"{'idle CPU (s)':>14}{'first-request (s)':>20}{'stop (s)':>10}")
    for r in polling:
        if "error" in r:
            print(r["_label"], "ERROR", r)
            continue
        print(f"{r['_label']:<22}{r['queue_get_calls_total']:>16}"
              f"{r['queue_get_calls_idle_window']:>18}"
              f"{r['idle_cpu_seconds']:>14.5f}{r['first_request_elapsed']:>20.3f}"
              f"{r['stop_elapsed']:>10.3f}")

    print("\n=== B. RRScheduler: baseline bug vs enhanced fix ===")
    for k in ("baseline", "enhanced"):
        r = rr.get(k, {})
        print(f"  {k}: completed={r.get('completed')} ok={r.get('ok')} "
              f"timed_out={r.get('timed_out')} elapsed={r.get('elapsed')} "
              f"thread_errors={r.get('scheduler_thread_errors')}")

    print("\n=== C. Fairness aging vs starvation ===")
    print(" ", json.dumps(fairness, ensure_ascii=False))

    print("\n=== D. FIFO/RR code dedup ===")
    print(" ", json.dumps(dedup))

    print(f"\nwritten -> {out_path}")

if __name__ == "__main__":
    main()
