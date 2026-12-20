# 基于 AIOS 的调度器增强与系统优化

> 南京大学《操作系统：设计与实现》期末大作业 · AgentOS 方向
> 面向「多 Agent 并发争抢有限 LLM 资源」场景的操作系统层调度优化

本项目基于开源 LLM Agent 操作系统 [AIOS](https://github.com/agiresearch/AIOS)（main `292d98f`）二次开发，针对其**任务调度层**的薄弱环节做增量增强，并用自搓的「受控 mock + 真 DeepSeek API」双轨 A/B 基准量化收益。

**一句话结论**：多 Agent 并发 + 有限 LLM 额度下，增强版调度器把 mock A/B 成功率 **0.667 → 1.000**、deadline miss **0.778 → 0.111**、依赖顺序违例 **10 → 0**；崩溃后可断点续跑（进度 0 → 33%）；相同问题只付一次 token（响应去重缓存）。

---

## 目录结构

```
.
├── AIOS-baseline/     # 上游 AIOS 原版（main 292d98f），FIFO 基线
├── AIOS-enhanced/     # 增强版：新增 PriorityScheduler 等，最小侵入
├── benchmark/         # 自搓评测：mock LLM + A/B 对比 + 补优化实验
│   ├── mock_llm_server.py      # 确定性 mock LLM（RPM 限流、可注入 429）
│   ├── run_ab.py               # A/B 对比入口（mock / real / crash / scalability）
│   ├── verify_features.py      # 11 项功能自检
│   ├── aggregate.py            # 多轮结果聚合（均值 ± 标准差）
│   └── exp_optimizations.py    # 补优化实验（轮询/老化/RR bug/去重）
├── docs/               # 课程报告与设计文档
└── README.md
```

---

## 做了什么（5 个增量）

| # | 增量 | 内容 |
|---|---|---|
| 1 | **PriorityScheduler**（核心） | 优先级 / EDF / 依赖触发 / 预算配额 / aging 公平性 / 滑动窗口限流 + 429 指数退避重试 |
| 2 | **请求级断点续跑** | SQLite checkpoint，崩溃重启后以相同 `request_id` 直接返回已完成结果，只补做未完成部分 |
| 3 | **LLM 响应去重缓存** | 规范化请求 SHA-256 精确匹配，命中直接复用、跳过 LLM 调用 |
| 4 | **事件驱动 + RR 修复** | 0.1s 轮询改为阻塞等待 + `STOP_SENTINEL`；RR 重写为真轮转并修复批处理 bug；FIFO/RR 去重（−32.2%） |
| 5 | **自搓 benchmark** | 受控 mock（6 轮）+ 真 API（3 轮）双轨 A/B，覆盖成功率/时延/吞吐/恢复/成本 |

新增文件见 `AIOS-enhanced/aios/scheduler/{meta,rate_limiter,cache,checkpoint,priority_scheduler,common}.py`，接入点改动见 `AIOS-enhanced/aios/hooks/modules/scheduler.py`、`runtime/launch.py`、`aios/syscall/syscall.py`、`aios/llm_core/adapter.py`、`aios/config/config.yaml`（新增 `scheduler:` 段，`scheduler_type: priority`）。

---

## 环境与安装

- Python 3.11+（开发环境 3.11.15）
- 依赖以 `AIOS-enhanced/requirements.txt` 为准

```bash
git clone <本仓库> && cd <仓库目录>
python -m venv .venv
# Windows
.venv/Scripts/python.exe -m pip install -r AIOS-enhanced/requirements.txt
# Linux/macOS
.venv/bin/python -m pip install -r AIOS-enhanced/requirements.txt
```

> mock 实验无需任何 LLM API key；真 API 实验需在项目根目录建 `.env`：
> `DEEPSEEK_API_KEY=<你的 key>`（已 gitignore，不会提交）。

---

## 复现

```bash
# 功能自检（纯 mock，无需 API key）—— 11 项全 PASS
.venv/Scripts/python.exe benchmark/verify_features.py

# A/B 基准：mock 8 任务 + 崩溃恢复
.venv/Scripts/python.exe benchmark/run_ab.py --suite all --tasks 8 --crash-after 6

# 补优化实验（轮询消除 / RR bug / 老化公平性 / 去重）
.venv/Scripts/python.exe benchmark/exp_optimizations.py

# 真 DeepSeek API（需先配好 .env）
.venv/Scripts/python.exe benchmark/run_ab.py --suite real --tag real2

# 多轮重复 + 聚合（均值 ± 标准差，输出到 benchmark/results/aggregate_summary.json）
.venv/Scripts/python.exe benchmark/aggregate.py
```

完整结果表与逐条分析见 `docs/AgentOS大作业报告.md`。

---

## 评测结果摘要（受控 mock，6 轮均值）

| 指标 | Baseline (FIFO) | Enhanced (Priority) |
|---|---|---|
| Success Rate | 0.667 | **1.000** |
| Deadline Miss Rate | 0.778 | **0.111** |
| 依赖顺序违例 | 10 | **0** |
| 高优先级首步耗时 (s) | 2.645 | **0.468** |
| Throughput (成功请求/s) | 4.48 | **6.35** |

- **崩溃恢复**：`os._exit` 硬杀后，新进程从 checkpoint 恢复 33% 进度并完成全部任务（baseline 进度归零）。
- **Scalability**：16 任务成功率 0.343 → 1.000（baseline 一次性爆发触发大量 429，enhanced 主动节流保持 1.0）。
- **真 API**：deadline miss 0.667 → 0.185，依赖违例 5 → 0，高优先级首步 2.959 → 1.696s。

---

## 原创代码边界

- **新增（自研）**：`AIOS-enhanced/aios/scheduler/{meta,rate_limiter,cache,checkpoint,priority_scheduler,common}.py`、`benchmark/` 全套。
- **修改（相对 baseline）**：`aios/scheduler/{fifo,rr}_scheduler.py`、`aios/hooks/stores/queue.py`、`aios/context/base.py`、`aios/hooks/modules/scheduler.py`、`runtime/launch.py`、`aios/syscall/syscall.py`、`aios/llm_core/adapter.py`、`aios/config/config.yaml`。
- **复用**：AIOS kernel 其余子系统（记忆 / LLM 路由 / 上下文）、Cerebrum SDK。所有新增策略默认关闭，显式配置才启用，对上游行为零破坏。

---

## 团队

丁培伦（221250065）、张鑫智（231250039）

## 参考

- [AIOS: LLM Agent Operating System](https://github.com/agiresearch/AIOS)（main `292d98f`，2026-07-20）
- K. Mei et al., *AIOS: LLM Agent Operating System*, COLM 2025, arXiv:2403.16971
- B. Rama et al., *Cerebrum (AIOS SDK)*, NAACL 2025
