# AIOS 调度器增强 Benchmark

本目录是 AgentOS 大作业的评测载体：一套自搓的并发工作负载、一个本地 OpenAI 兼容
mock LLM（可控延迟 / RPM 限流 / 429），以及 A/B 驱动脚本。

## 目录

| 文件 | 作用 |
|---|---|
| `mock_llm_server.py` | 本地 OpenAI 兼容 `/v1/chat/completions`（确定性响应、可配延迟、滑动窗口 RPM），超限返回 429；`GET /stats`、`POST /reset` |
| `run_benchmark.py` | 单次运行器：在指定 kernel 目录（`AIOS-baseline` 或 `AIOS-enhanced`）上跑工作负载，输出 JSON（单次 / 崩溃阶段1 / 恢复阶段2） |
| `run_ab.py` | A/B 驱动：自动起 mock、依次跑 baseline / enhanced、崩溃恢复两阶段、Scalability(4/8/16 任务)、真 DeepSeek API 小样本，汇总输出 |
| `verify_features.py` | 单项功能自检 11 项（优先级顺序、EDF、依赖、缓存、429 重试、预算延迟、RR 轮转+bug 修复、aging 防饿死、context 快照、增强 FIFO 事件驱动 stop/sentinel 清理） |
| `aggregate.py` | 汇总多轮重复运行的 `ab_results.json`（mock 6 轮 / real 3 轮 / scalability 3 轮），输出均值±标准差表到 `results/aggregate_summary.json` |
| `polling_probe.py` | 单 kernel/scheduler 的空闲 `queue.get` 唤醒次数、空闲 CPU、首请求延迟、stop 耗时探针 |
| `rr_probe.py` | 对比 baseline RR（`TypeError: 'LLMSyscall' object is not iterable`）与 enhanced RR（成功） |
| `fairness_probe.py` | 洪泛高优先级任务下低优先级请求的 aging 关闭/开启对比 |
| `exp_optimizations.py` | 驱动以上探针，输出补优化实验（轮询/RR/公平性/去重）到 `results/exp_optimizations.json` |
| `results/` | 运行产物（`.gitignore` 已忽略）；`latest.json` 为最近一次 summarize |

## 运行

```bash
cd C:/Users/love/Desktop/self/agentos
# 功能自检（本地 mock，约 15 秒）
./.venv/Scripts/python.exe benchmark/verify_features.py
# 补优化实验（轮询唤醒/首请求延迟/RR bug/aging/代码去重，约 30 秒）
./.venv/Scripts/python.exe benchmark/exp_optimizations.py
# 受控 A/B + 崩溃恢复 + Scalability + 真 API（约 2-3 分钟；真 API 需要 .env 中的 DEEPSEEK_API_KEY）
./.venv/Scripts/python.exe benchmark/run_ab.py --suite all --tasks 8 --crash-after 6
# 只跑受控 mock（含崩溃恢复）
./.venv/Scripts/python.exe benchmark/run_ab.py --suite mock --tasks 8 --crash-after 6
# 只跑真 DeepSeek API 小样本（4 任务 / 9 请求/组）
./.venv/Scripts/python.exe benchmark/run_ab.py --suite real
# 多轮重复后聚合（均值±标准差）
./.venv/Scripts/python.exe benchmark/aggregate.py
```

## 工作负载（`run_benchmark.py`）

- 4 类异构 Agent：`opinion-monitor`(prio 8, alerts)、`stock-alerts`(prio 10, alerts)、
  `rss-digest`(prio 2, digest)、`job-refresh`(prio 5, digest)，每个任务 2~3 个 LLM 步骤。
- 所有步骤请求**同时**投递到 kernel（后续步骤带 `depends_on` 或由任务线程顺序发出），
  用于检验依赖触发调度：enhanced 会阻塞直到前置完成；baseline FIFO 忽略依赖直接并发。
- 每 3 个任务中的第 1 个是"共享摘要"任务；第 2 个是与它 prompt 完全相同的重复任务，
  且依赖原任务的对应步骤（模拟"另一个 Agent 稍后问同样的问题"）→ enhanced 命中响应去重缓存。
- 元数据（priority / deadline / depends_on / budget_group / request_id）通过
  `aios.scheduler.meta.attach_schedule_meta` 挂在 query 上；baseline 直接忽略。

## 指标

- Success Rate、Deadline Miss Rate、Dependency Violations（步 k 在步 k-1 完成前/几乎同时完成）
- Throughput（成功请求数 / span）、span、avg / p95 elapsed
- 高/低优先级请求首步耗时（priority 效果；排除依赖等待与重复任务）
- Cost：mock `ok` 调用次数、enhanced 缓存命中与节省 token
- Crash：崩溃时 checkpoint 进度（Progress Rate）、恢复阶段 LLM 调用数、恢复后成功率
- Scalability：任务数 4 / 8 / 16 下的成功率、吞吐、span

## 受控 mock vs 真 API

- **mock**：可重复、零成本、可精确设置 RPM 上限与延迟，用来验证"限流竞争 / 优先级 /
  deadline / 崩溃恢复 / 规模扩展"这些需要多轮重复的系统层结论。
- **real**（DeepSeek `deepseek-chat`）：用来证明同一套代码在真实 API 上行为一致
  （成功率、依赖顺序、缓存、token 统计）；每次 9+9 个小请求。
- 真 API 的 deadline 由 `--deadline-scale` 缩放（驱动脚本对 real 使用 1.4），
  以匹配真实网络 + 模型延迟。

## 复现性与注意

- 每组结果在 `results/<timestamp>/` 下：`ab_results.json` + 每个子运行的 JSON
  （含逐请求记录）与状态目录（checkpoint / cache SQLite）。
- 依赖安装：`uv venv --python 3.11 .venv` + `requirements.txt`；**注意**
  `requirements.txt` 锁的 `numpy==1.24.3` 与新版 `pyarrow` 冲突，需
  `uv pip install "numpy>=2.0"`。
- `agentos/.env` 存 `DEEPSEEK_API_KEY`（已 gitignore，勿提交）。
