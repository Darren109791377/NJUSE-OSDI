from __future__ import annotations

import glob
import json
import math
import os
import statistics
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS = os.path.join(HERE, "results")

MOCK_MIN_TS = "20261217-222540"   # after scheduler + workload fixes
REAL_MIN_TS = "20261217-223411"   # after deadline-scale 1.4

def g(d, *keys, default=None):
    cur = d
    for k in keys:
        if not isinstance(cur, dict):
            return default
        cur = cur.get(k)
    return cur if cur is not None else default

def load_runs():
    runs = []
    for path in sorted(glob.glob(os.path.join(RESULTS, "*", "ab_results.json"))):
        ts = os.path.basename(os.path.dirname(path))
        try:
            with open(path, encoding="utf-8") as fh:
                runs.append((ts, json.load(fh)))
        except Exception:
            continue
    return runs

def ms(values):
    vals = [v for v in values if isinstance(v, (int, float))]
    if not vals:
        return None
    if len(vals) == 1:
        return (vals[0], 0.0)
    return (statistics.mean(vals), statistics.stdev(vals))

def fmt(m):
    if m is None:
        return "-"
    mean, std = m
    return f"{mean:.3f} ± {std:.3f}"

def collect(runs):
    out = {"mock": {"baseline": [], "enhanced": []},
           "crash": {"baseline": [], "enhanced": []},
           "real": {"baseline": [], "enhanced": []},
           "scalability": {}}
    sources = {"mock": [], "crash": [], "real": [], "scalability": []}
    for ts, data in runs:
        if ts >= MOCK_MIN_TS and data.get("mock"):
            if ts not in sources["mock"]:
                sources["mock"].append(ts)
            for k in ("baseline", "enhanced"):
                s = g(data, "mock", k, "summary")
                if not s:
                    continue
                rec = dict(s)
                rec["_mock_ok"] = g(data, "mock", k, "mock_stats", "ok")
                rec["_mock_rate_limited"] = g(data, "mock", k, "mock_stats", "rate_limited")
                rec["_cache_hits"] = g(data, "mock", k, "summary", "enhanced_summary", "cache", "hits")
                rec["_saved_tokens"] = g(data, "mock", k, "summary", "enhanced_summary", "cache", "saved_tokens")
                out["mock"][k].append(rec)
        if ts >= MOCK_MIN_TS and data.get("crash"):
            if ts not in sources["crash"]:
                sources["crash"].append(ts)
            for k in ("baseline", "enhanced"):
                c = g(data, "crash", k)
                if not c:
                    continue
                out["crash"][k].append({
                    "progress_at_crash": c.get("progress_at_crash"),
                    "done_at_crash": c.get("cp_done_at_crash"),
                    "phase2_llm_ok": g(c, "mock_phase2", "ok"),
                    "phase2_success_rate": g(c, "phase2_summary", "success_rate"),
                    "total": c.get("total_requests"),
                })
        if ts >= REAL_MIN_TS and data.get("real"):
            if ts not in sources["real"]:
                sources["real"].append(ts)
            for k in ("baseline", "enhanced"):
                s = g(data, "real", k, "summary")
                if not s:
                    continue
                rec = dict(s)
                rec["_cache_hits"] = g(data, "real", k, "summary", "enhanced_summary", "cache", "hits")
                rec["_saved_tokens"] = g(data, "real", k, "summary", "enhanced_summary", "cache", "saved_tokens")
                out["real"][k].append(rec)
        if ts >= MOCK_MIN_TS and data.get("scalability"):
            if ts not in sources["scalability"]:
                sources["scalability"].append(ts)
            for n_tasks, entry in data["scalability"].items():
                bucket = out["scalability"].setdefault(n_tasks, {"baseline": [], "enhanced": []})
                for k in ("baseline", "enhanced"):
                    s = g(entry, k, "summary")
                    if s:
                        bucket[k].append({
                            "success_rate": s.get("success_rate"),
                            "throughput_rps": s.get("throughput_rps"),
                            "span_seconds": s.get("span_seconds"),
                            "p95_elapsed": s.get("p95_elapsed"),
                            "cache_hits": g(s, "enhanced_summary", "cache", "hits"),
                        })
    return out, sources

def main():
    runs = load_runs()
    out, sources = collect(runs)

    def series(records, key):
        return [r.get(key) for r in records if isinstance(r.get(key), (int, float))]

    print("sources:")
    for k, v in sources.items():
        print(f"  {k}: {v}")

    summary = {"sources": sources}
    for suite, metrics in (
        ("mock", ["success_rate", "errors_429", "deadline_miss_rate", "dependency_violations",
                  "avg_elapsed", "p95_elapsed", "high_priority_step1_avg_elapsed",
                  "low_priority_step1_avg_elapsed", "span_seconds", "throughput_rps",
                  "_mock_ok", "_mock_rate_limited", "_cache_hits", "_saved_tokens"]),
        ("real", ["success_rate", "deadline_miss_rate", "dependency_violations",
                  "avg_elapsed", "p95_elapsed", "high_priority_step1_avg_elapsed",
                  "low_priority_step1_avg_elapsed", "span_seconds", "throughput_rps",
                  "_cache_hits", "_saved_tokens"]),
    ):
        n = len(next(iter(out[suite].values()))) if out[suite] else 0
        print(f"\n[{suite}] n={n} runs per kernel")
        print(f"{'metric':<32}{'baseline (mean±std)':>24}{'enhanced (mean±std)':>24}")
        tbl = {}
        for key in metrics:
            b = ms(series(out[suite]["baseline"], key))
            e = ms(series(out[suite]["enhanced"], key))
            tbl[key] = {"baseline": b, "enhanced": e}
            print(f"{key:<32}{fmt(b):>24}{fmt(e):>24}")
        summary[suite] = tbl

    print("\n[crash recovery]")
    print(f"{'metric':<24}{'baseline':>20}{'enhanced':>20}")
    crash_tbl = {}
    for key in ("progress_at_crash", "done_at_crash", "phase2_llm_ok", "phase2_success_rate"):
        b = ms(series(out["crash"]["baseline"], key))
        e = ms(series(out["crash"]["enhanced"], key))
        crash_tbl[key] = {"baseline": b, "enhanced": e}
        print(f"{key:<24}{fmt(b):>20}{fmt(e):>20}")
    summary["crash"] = crash_tbl

    print("\n[scalability]")
    print(f"{'tasks':<7}{'kernel':<11}{'success_rate':>18}{'throughput_rps':>20}"
          f"{'span_s':>18}{'p95_elapsed':>18}{'cache_hits':>14}")
    scal_tbl = {}
    for n_tasks in sorted(out["scalability"], key=int):
        scal_tbl[n_tasks] = {}
        for k in ("baseline", "enhanced"):
            recs = out["scalability"][n_tasks][k]
            row = {key: ms(series(recs, key)) for key in
                   ("success_rate", "throughput_rps", "span_seconds", "p95_elapsed", "cache_hits")}
            scal_tbl[n_tasks][k] = row
            cache = "-" if row["cache_hits"] is None else fmt(row["cache_hits"])
            print(f"{n_tasks:<7}{k:<11}{fmt(row['success_rate']):>18}"
                  f"{fmt(row['throughput_rps']):>20}{fmt(row['span_seconds']):>18}"
                  f"{fmt(row['p95_elapsed']):>18}{cache:>14}")
    summary["scalability"] = scal_tbl

    out_path = os.path.join(RESULTS, "aggregate_summary.json")
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(summary, fh, indent=2, ensure_ascii=False)
    print(f"\nwritten -> {out_path}")

if __name__ == "__main__":
    main()
