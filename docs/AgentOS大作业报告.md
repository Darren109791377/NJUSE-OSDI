# 基于 AIOS 的调度器增强与系统优化

> 面向多 Agent 并发争抢有限 LLM 资源的操作系统层调度优化

| 项目 | 内容 |
|---|---|
| 课程 | 操作系统：设计与实现（期末大作业） |
| 团队 | 丁培伦（221250065）、张鑫智（231250039） |
| 开源基座 | AIOS <https://github.com/agiresearch/AIOS>（main `292d98f`，2026-07-20）+ Cerebrum SDK |
| 开发方式 | 基于开源项目二次开发（最小侵入） |
| 大模型 | DeepSeek `deepseek-chat`（OpenAI 兼容，经 litellm） |
| 评测方式 | 自搓受控 mock（6 轮）+ 真 API（3 轮）双轨 A/B |
| 日期 | 2026-12 |

---

## 摘要

多 Agent **并发**争抢**同一份有限 LLM 资源**的场景下，调度层的能力直接决定系统的成功率、时延与成本。本项目基于开源 LLM Agent 操作系统 AIOS（main `292d98f`），针对其任务调度层的薄弱环节做增量增强：新增 `PriorityScheduler`（优先级 / EDF / 依赖触发 / 预算配额 / aging 公平性 / 限流退避）、请求级 SQLite checkpoint 断点续跑、LLM 响应去重缓存，并将 0.1s 超时轮询改为事件驱动阻塞等待、重写 RR 为真轮转并修复其批处理 bug、消除 FIFO/RR 重复代码。在自搓受控 mock（6 轮）与真 DeepSeek API（3 轮）双轨 A/B 基准上，增强版相对基线：mock 成功率 **0.667→1.000**、deadline miss **0.778→0.111**、依赖顺序违例 **10→0**、高优先级首步耗时 **2.645s→0.468s**；真 API deadline miss **0.667→0.185**、依赖违例 **5→0**；崩溃恢复进度 **0→33%**；16 任务成功率 **0.343→1.000**；空闲唤醒 **84→0 次/3s**、首请求延迟 **1.15s→0.19s**、停机 **1.02s→2ms**、老化防饿死 **2.26×**、FIFO/RR 代码 **−32.2%**。

---

## 1. 绪论

### 1.1 背景与动机

单 Agent 流水线应用（一个脚本顺序调几次 LLM）体现不出"操作系统"的价值——就像单进程程序看不出 CPU 调度器的价值。AgentOS 的必要性在以下条件才成立：

> 多个 Agent **并发**运行、争抢**同一份有限资源**（LLM 调用额度 / token 预算），
> 需要**优先级 / 依赖 / 限流 / 恢复**。

本项目的场景是 N 个长期 Agent（舆情监控、自选股公告、RSS 汇总、招聘刷新）并发运行在同一个受限的 LLM 额度上：每个机制都有"没有它系统就出问题"的对应物——无优先级则紧急任务被慢任务饿死；无依赖触发则步骤乱序执行；无限流退避则 429 直接失败；无 checkpoint 则崩溃后全部重做；无去重缓存则相同问题重复付费。

### 1.2 从传统 OS 到 AgentOS 的对应

AgentOS 把 LLM Core 类比为 CPU、把 Agent 发出的 syscall 类比为进程，其调度层直接对应操作系统的 CPU 调度器。本项目的增量正是落在这一层：

| 传统 OS | AgentOS 对应 | 本项目 |
|---|---|---|
| 进程 / PCB | Agent 任务 / syscall | 请求级元数据（priority / deadline / depends_on / budget_group / request_id） |
| CPU 调度算法 | FIFO / RR | 新增 PriorityScheduler（优先级 / EDF） |
| 同步原语 / 条件变量 | 依赖触发 | `depends_on` 阻塞表 + 完成释放 |
| CPU 时间配额 / cgroup | token 预算 | budget_group 滑动配额窗口 |
| 限流 / 重试 | 429 处理 | 滑动窗口 RPM/TPM 节流 + 指数退避重试 |
| 持久化 / 崩溃恢复 | 任务状态 | SQLite 请求级 checkpoint |
| 页缓存 / 去重 | 记忆 / 缓存 | 规范化请求 key 的响应级去重缓存 |
| 忙等 vs 阻塞等待 | 0.1s 轮询 | 事件驱动阻塞 `queue.get` + `Condition.wait` |

### 1.3 本文工作与贡献

1. 在真实开源 AIOS 上实现**调度器增强**：优先级 / EDF / 依赖 / 预算 / aging 公平性 / 限流退避，均以"新增文件 + 配置接入"的最小侵入方式落地，原版 FIFO/RR 保留作 baseline。
2. 补齐**请求级断点续跑**（checkpoint）与 **LLM 响应去重缓存**，覆盖调度之外的状态与成本两个维度。
3. 顺手修复**事件驱动阻塞等待、RR 真轮转 + 批处理 bug、FIFO/RR 去重**。
4. 用**自搓受控 mock + 真 API 双轨 A/B** 量化收益，并对设计文档列出的 7 个基线问题逐条闭环。

---

## 2. 相关工作与基线分析

### 2.1 相关工作

AIOS [1] 提出 LLM Agent 操作系统的抽象（LLM Core 类比 CPU、Agent 类比应用、syscall 类比系统调用），其"记忆 / LLM 模型路由（SmartRouting）/ 上下文"子系统已经比较成熟；真正薄弱的是**任务调度层**（`aios/scheduler/` 只有 FIFO 与名不副实的 RR）。Cerebrum [3] 是 AIOS 的 Agent 开发 SDK（本项目经其 `SyscallExecutor` 提交请求）。评测范式参考：AIOS（系统层收益：Throughput / Latency / Scalability）、AgentBoard [4]（Progress Rate）、CRAB / AutoGen [5][6]（Efficiency / Cost）。

### 2.2 基线审计：任务调度层的七个问题

通读 `aios/scheduler/`、`aios/hooks/stores/queue.py`、`aios/syscall/__init__.py`、`aios/llm_core/adapter.py`、`aios/context/base.py` 后，对照提交 `292d98f` 确认以下问题（行号以该提交为准，与早期设计文档略有出入，如 RR bug 在 `rr_scheduler.py:181`）：

| # | 现状不足（代码证据） | 对应增量 |
|---|---|---|
| 1 | 只有 FIFO 与"time_slice"两种策略，**无优先级 / 截止期 / 依赖 / 预算 / 公平性**；`Syscall` 有 `priority` 字段与 `set_priority`（`syscall/__init__.py:61,141`），但没有任何调度器读取它 | 增量一 |
| 2 | `RRScheduler` 名不副实：只是 `set_time_limit(time_slice)`（`rr_scheduler.py:137`），无真正轮转/抢占 | 增量一 |
| 3 | 限流**只检测不处理**：`RateLimitError` 仅映射成 429（`llm_core/adapter.py:405`），无退避重试、无请求前节流 | 增量一 |
| 4 | **无持久化 checkpoint**：`BaseContextManager.gen_snapshot/gen_recover` 是空壳（`context/base.py:6-22`） | 增量二 |
| 5 | 缺 **LLM 响应级去重缓存**（跨 Agent 共享记忆 AIOS 已有，不重复造） | 增量三 |
| 6 | 队列空时 `q.get(timeout=0.1)` 的 0.1s 轮询（`hooks/stores/queue.py:8`） | 增量四 |
| 7 | FIFO/RR 大量复制；RR `process_llm_requests` 把**单个** syscall 传给要求 `List` 的批处理函数（`rr_scheduler.py:181`） | 增量四 |

---

## 3. 系统设计

![图1 AIOS 分层架构与本项目增强点定位](images/图1%20分层架构与传统OS对应.jpg)

### 3.1 总体架构（增强部分以新增文件为主，最小侵入）

![图2 增强版调度链路数据流（PriorityScheduler 内部）](images/图2%20增强版调度链路数据流.jpg)

### 3.2 五个增量

1. **PriorityScheduler（核心）**：`BaseScheduler` 的替换实现，新增在 `aios/scheduler/`：
   - `meta.py`：`ScheduleMeta(priority, deadline, depends_on, budget_group, request_id)`；
   - 就绪队列 `heapq`：priority 模式键 `(-priority, deadline)`，EDF 模式 `(deadline, -priority)`；
   - 依赖触发：未满足 `depends_on` 的请求进 blocked 表，前置完成后自动进入就绪队列（支持子请求先到）；
   - 并发上限：`max_concurrent_requests` 在**分发层**生效（空闲槽位不足时请求留在堆中，新到高优先级可超越低优先级）；
   - **公平性（aging 老化）**：就绪队列中等待时间按 `aging_rate`（默认 0.5 点/秒，可配）提升有效优先级，防止低优先级请求被持续高优先级流饿死（`_dynamic_key` 动态重算优先级）；
   - 预算配额：每组滑动配额窗口（`token_budget`, `window_seconds`），超额请求延迟到下一窗口；
   - 限流：`RateLimiter` 滑动窗口（RPM/TPM）主动节流 + 响应 429/408/5xx 指数退避 + 抖动重试。
2. **任务级断点续跑（State）**：`checkpoint.py` SQLite 表 `request_checkpoint`，状态 pending/running/done/failed + 响应 + token 用量；**先落盘再唤醒 Agent**，崩溃后请求以相同 `request_id` 重投时直接返回已完成结果，只执行未完成部分。
3. **LLM 响应去重缓存（成本）**：`cache.py` SQLite 表 `llm_cache`，key = 规范化请求（messages/tools/llms/temperature/max_new_tokens/return_type/response_format）的 SHA-256；命中直接复用、不消耗限流额度、统计命中率与节省 token。
4. **轮询改事件驱动阻塞等待 + RR 重写 + RR bug 修复 + FIFO/RR 去重**：
   - `hooks/stores/queue.py` 的 `getMessage` 改为无超时阻塞 `q.get(block=True)`（依赖 Queue 内部条件变量，入队即唤醒），新增 `STOP_SENTINEL` / `stopMessage` 用于停机唤醒；`PriorityScheduler` 分发线程的 `Condition.wait` 也改为无超时事件驱动（停止/完成/入队时 notify）；`stop()` 发送 sentinel 并在 join 后 `cleanup_sentinels` 防止残留影响下一次调度器实例；
   - `RRScheduler` 重写为**真正的按 Agent 轮转**：每轮每个有积压请求的 Agent 恰好获得一次调度机会并轮换起点，`time_slice` 作为该轮 `syscall.time_limit`；修复原 bug（原实现把单个 syscall 传给要求 `List` 的批处理函数抛出 `TypeError: 'LLMSyscall' object is not iterable`）；
   - 新增 `aios/scheduler/common.py`，集中队列阻塞/唤醒/去重与单/批 syscall 执行逻辑，FIFO 与 RR 共用，消除复制粘贴代码（FIFO+RR 共 640 行 → 434 行，−32.2%）；
   - **上下文快照**：原本为空壳的 `BaseContextManager.gen_snapshot/gen_recover` 实现为原子 JSON 快照（`context_restoration/<pid>.json`）与读取恢复。
5. **并发 benchmark**：本地 mock LLM + 真 DeepSeek 双轨 A/B（见第 5 章）。

### 3.3 接入方式

- `aios/hooks/modules/scheduler.py` 新增 `priority_scheduler_nonblock`；
- `runtime/launch.py` 的 `initialize_scheduler` 按 `scheduler.scheduler_type: "priority"` 选择；
- `aios/syscall/syscall.py` 把 query 上的 `_schedule_meta` 拷贝到 syscall（并保证默认 request_id）；
- `aios/llm_core/adapter.py` 两处极小改动：
  - `execute_llm_syscalls(..., notify_agents=True)`：为 False 时只写响应不 `event.set()`，让调度器能在唤醒 Agent 前检查 429 并重试；
  - 记录真实 `usage` 到 `syscall._usage`，供预算/限流/成本统计。
- 配置：enhanced 的 `aios/config/config.yaml` 增加 `scheduler:` 段（`scheduler_type: priority`、`strategy`、`max_concurrent_requests`、`rpm_limit`/`tpm_limit`、checkpoint/cache 路径、`budget_groups` 等）。baseline 保持原样（FIFO）。

### 3.4 文件清单

新增：`AIOS-enhanced/aios/scheduler/{meta,rate_limiter,cache,checkpoint,priority_scheduler,common}.py`、`benchmark/{mock_llm_server,run_benchmark,run_ab,verify_features,aggregate}.py`、`benchmark/{polling_probe,rr_probe,fairness_probe,exp_optimizations}.py`。
修改（相对 baseline）：`aios/scheduler/{fifo,rr}_scheduler.py`（事件驱动 + RR 真轮转/去重）、`aios/hooks/stores/queue.py`（阻塞等待 + sentinel）、`aios/context/base.py`（快照实现）、`aios/hooks/modules/scheduler.py`、`runtime/launch.py`、`aios/syscall/syscall.py`、`aios/llm_core/adapter.py`、`aios/config/config.yaml`（新增段）。

---

## 4. 实现细节（关键设计点）

- **为什么用 `object.__setattr__` 挂元数据**：Cerebrum 的 `LLMQuery` 是 Pydantic v2 模型，普通赋值会报 `ValueError: no field`，`object.__setattr__` 把属性写入 `__dict__`，不修改外部 SDK，也不污染缓存 key（缓存 key 显式只取内容字段）。
- **为什么加 `notify_agents`**：原 adapter 在 429 响应时也 `finished=True`、`event.set()`，Agent 线程立刻拿到错误；调度器无法透明重试。加开关后响应照常写回 syscall，但 event 由调度器在重试/收尾后统一触发。
- **checkpoint 先落盘再 `event.set()`**：保证"Agent 看到结果即已持久化"，崩溃恢复时不丢已完成项。
- **分发层并发上限**：仅靠线程池 max_workers 不够——线程池队列是 FIFO，后来到达的高优先级请求会被已入队请求压住；因此在 `_dispatch_loop` 里用 `_inflight_count` 控制，空闲槽位才出堆。
- **预算/限流边界**：token 使用优先取 adapter 记录的真实 usage，取不到时按字符数/4 估算；限流窗口与 mock 的 2s 窗口对齐时仍有极少量边界 429（客户端 SDK 内部重试兜底，实测增强版最终 0 错误）。

---

## 5. 评测

![图3 双轨 A/B 评测流程](images/图3%20双轨AB评测流程.jpg)

### 5.1 方法

- **受控 mock**：`benchmark/mock_llm_server.py`（确定性响应、固定延迟 0.3s、滑动窗口 RPM=12 / 2s，超限 429），保证可重复、可对比；负载 8 任务 / 18 个 LLM 请求，4 类 Agent 优先级 2~10、deadline 1.6~3.8s、两个 budget group、含 2 个重复请求。
- **真 DeepSeek API**：4 任务 / 9 请求/组，`deepseek-chat`，deadline×1.4，验证真实环境行为。
- **A/B**：同一负载分别驱动 `AIOS-baseline`（FIFO 1.0s 批量）与 `AIOS-enhanced`（PriorityScheduler, `max_concurrent_requests=4`，rpm=12/2s 主动限流，重试 4 次）。
- **崩溃恢复**：phase1 运行到 6 个请求完成时 `os._exit(0)` 硬崩溃；phase2 新进程、同一 checkpoint DB 重投同一批 request_id。
- **Scalability**：任务数 4 / 8 / 16（9 / 18 / 36 个请求）。

### 5.2 受控 mock A/B（6 轮重复，均值±标准差）

| 指标 | Baseline (FIFO) | Enhanced (Priority) |
|---|---|---|
| Success Rate | 0.667 ± 0.000 | **1.000 ± 0.000** |
| 429 错误数 | 6.000 ± 0.000 | **0.000 ± 0.000** |
| Deadline Miss Rate | 0.778 ± 0.000 | **0.111 ± 0.000** |
| 依赖顺序违例 | 10.000 ± 0.000 | **0.000 ± 0.000** |
| avg elapsed (s) | 2.624 ± 0.045 | **1.128 ± 0.023** |
| p95 elapsed (s) | 2.677 ± 0.046 | 2.789 ± 0.031 |
| 高优先级首步耗时 (s) | 2.645 ± 0.041 | **0.468 ± 0.007** |
| 低优先级首步耗时 (s) | 2.627 ± 0.055 | 0.797 ± 0.009 |
| span (s) | 2.678 ± 0.046 | 2.836 ± 0.038 |
| Throughput (成功请求/秒) | 4.482 ± 0.077 | **6.347 ± 0.085** |
| mock 实际 LLM 调用 (ok) | 12.000 ± 0.000 | **16.000 ± 0.000**（18 请求 − 2 缓存命中） |
| mock 返回 429 的总次数（含客户端内部重试） | 18.000 ± 0.000 | 3.333 ± 0.516* |

\* enhanced 的 3.3 次是"调度器限流窗口 vs mock 滑窗"毫秒级边界竞态，由 OpenAI 客户端内部重试兜底（调度器最终错误 0、重试计数 0）；其余各轮数据方差极小（std ≤ 0.05s），受控条件高度可复现。

Enhanced 内部统计（各轮一致）：cache hits 2 / 18（命中率 11.1%，节省 142 token）；dependency-blocked 11；checkpoint 18/18 done。说明：baseline 把整批请求一次性并发，超过 RPM 的 6 个请求 429 后直接返回错误（Agent 拿到 error）；enhanced 主动节流 + 重试全部成功，且优先级高的首步请求显著更早完成（0.468s vs 0.797s），依赖步骤严格按序（违例 10→0），重复 prompt 命中缓存跳过 2 次 LLM 调用。

![图4 受控 mock A/B 主指标对比](images/图4%20受控mock%20AB主指标对比.jpg)

### 5.3 真 DeepSeek API A/B（3 轮重复，均值±标准差）

| 指标 | Baseline | Enhanced |
|---|---|---|
| Success Rate | 1.000 ± 0.000 | 1.000 ± 0.000 |
| Deadline Miss Rate | 0.667 ± 0.192 | **0.185 ± 0.170** |
| 依赖顺序违例 | 5.000 ± 0.000 | **0.000 ± 0.000** |
| avg elapsed (s) | 2.941 ± 0.437 | **2.059 ± 0.227** |
| p95 elapsed (s) | 2.965 ± 0.440 | 3.122 ± 0.295 |
| 高优先级首步耗时 (s) | 2.959 ± 0.438 | **1.696 ± 0.283** |
| 低优先级首步耗时 (s) | 2.935 ± 0.436 | 1.813 ± 0.541 |
| span (s) | 2.967 ± 0.438 | 3.272 ± 0.242 |
| Throughput (rps) | 3.079 ± 0.463 | 2.761 ± 0.209 |
| 缓存命中 | — | 2.000 ± 0.000（22.2%，节省 110 token） |

说明：真实 API 无硬 RPM 限制且延迟波动大（3 轮 baseline 平均 2.94s、enhanced 2.06s），Enhanced 的并发上限 4 使 3 步子任务链的 span 略长于 baseline 的全并发（3.27 vs 2.97s，吞吐略低），但高优先级步骤更早（1.696 vs 2.959s），deadline miss 更低（0.667→0.185），依赖顺序 0 违例，缓存命中稳定 2/9 节省 110 token。3 轮方差见 std；小样本仅作"真实 API 行为一致"验证，系统层结论以受控 mock 多轮为准。

![图5 真 DeepSeek API A/B 对比](images/图5%20真DeepSeek%20API%20AB对比.jpg)

### 5.4 崩溃恢复（mock，6 轮重复，均值±标准差）

| | Baseline | Enhanced |
|---|---|---|
| 崩溃时已完成 | —（无持久化） | 6.0 / 18（Progress Rate **0.333 ± 0.000**） |
| 恢复阶段 LLM 实调次数 | 12.000 ± 0.000（全部重做，6 个 429 失败） | **9.833 ± 0.408**（6 个从 checkpoint 直接返回，其余 12 个中再省 ~2 次缓存命中） |
| 恢复后最终成功率 | 0.667 ± 0.000 | **1.000 ± 0.000** |

说明：baseline 无持久化，崩溃后无法保留进度（Progress Rate = 0）；enhanced 进程被 `os._exit` 硬杀后，新进程读取 checkpoint 恢复了 33% 进度并完成全部任务。5 轮中 4 轮恢复阶段仅需 10 次 LLM 调用，1 轮为 9 次（取决于崩溃时缓存已写入哪几条重复请求）。

![图6 崩溃恢复与断点续跑流程](images/图6%20崩溃恢复与断点续跑流程.jpg)

### 5.5 Scalability（mock，3 轮重复，均值±标准差；4 / 8 / 16 任务 = 9 / 18 / 36 请求）

| 任务数 | Kernel | Success Rate | Throughput (rps) | span (s) | p95 elapsed (s) | 缓存命中 |
|---|---|---|---|---|---|---|
| 4 | baseline | 1.000 ± 0.000 | 5.880 ± 0.133 | 1.531 ± 0.035 | 1.531 ± 0.035 | — |
| 4 | enhanced | 1.000 ± 0.000 | **8.471 ± 0.342** | **1.064 ± 0.042** | **1.035 ± 0.039** | 2.0 |
| 8 | baseline | 0.667 ± 0.000 | 4.214 ± 0.385 | 2.863 ± 0.249 | 2.861 ± 0.247 | — |
| 8 | enhanced | **1.000 ± 0.000** | **6.306 ± 0.132** | 2.855 ± 0.059 | **2.782 ± 0.052** | 2.0 |
| 16 | baseline | 0.343 ± 0.000 | 4.373 ± 0.054 | 2.744 ± 0.034 | 2.735 ± 0.030 | — |
| 16 | enhanced | **1.000 ± 0.000** | **6.522 ± 0.578** | 5.397 ± 0.504 | 4.971 ± 0.409 | 6.0 |

分析：并发规模越大，baseline 一次性爆发越严重，429 比例上升（成功率 1.0→0.667→0.343）；enhanced 主动节流使成功率保持 1.0，吞吐稳定 5.9~8.5 rps（受 RPM 约束的理论上限附近）；16 任务 span 变长（5.40s）是 36 个请求 ÷ 12 RPM × 2s 窗口 ≈ 3 个窗口的必然结果，属限流约束而非系统损耗。缓存命中随规模增长（2→6）——重复摘要任务随任务数增多。

![图7 Scalability 成功率与吞吐曲线](images/图7%20Scalability成功率与吞吐曲线.jpg)

### 5.6 功能自检（`benchmark/verify_features.py`，全部 PASS）

| 用例 | 结果 |
|---|---|
| priority 顺序 | 第 1 个到达请求立即分发，其余按优先级分发 `[1, 10, 9, 8, 3, 2]`（期望一致） |
| priority 等待 | 高优先级最大等待 1.256s < 低优先级最小等待 1.680s |
| EDF 顺序 | `[blocker, d4, d2, d3, d1]` 按 deadline 升序（期望一致） |
| 依赖（子请求先到） | 子请求等待父请求完成（早于父完成时为 false，完成后 Δ=0.164s） |
| 缓存 | 相同请求第二次 mock 调用数不变（1→1），cache hits=1 |
| 429 重试 | 8/8 成功，scheduler 重试 4 次、捕获 429 4 次，mock 记录 22 次 429 后成功 |
| 预算配额 | token_budget=30 组 6 个请求全部完成，发生 5 次预算延迟（4.16s > 窗口 0.8s） |

### 5.7 七个原始问题的闭环与补优化实验

针对设计文档第 1.3 节的 7 个问题，逐条闭环（全部已实现并有测试/实验）：

| # | 问题 | 闭环方式 | 验证 |
|---|---|---|---|
| 1 | 无优先级/截止期/依赖/预算/公平性；`priority` 死代码 | PriorityScheduler：priority/EDF/依赖/预算/aging 防饿死 | `verify_features` 7 项 + 老化实验 2.26× |
| 2 | RR 名不副实 | 重写为按 Agent 真轮转（每轮每 Agent 一次机会、轮换起点，`time_slice` 为 time_limit） | `rr_round_robin_and_bugfix` + RR 对比实验 |
| 3 | 429 只检测不处理 | `RateLimiter` 主动节流 + 指数退避抖动重试（`notify_agents=False` 重试先于唤醒 Agent） | `rate_limit_retry_all_succeed` + A/B 成功率 0.667→1.0 |
| 4 | 无持久化 checkpoint（`gen_snapshot/gen_recover` 空壳） | `checkpoint.py` 请求级 SQLite checkpoint + `BaseContextManager` 实现原子 JSON 快照/恢复 | 崩溃恢复 6 轮 + `context_snapshot_recover` |
| 5 | 无 LLM 响应去重缓存 | `cache.py` 规范化 key 精确响应缓存 | `cache_hit_skips_llm` + A/B 命中 2/18、real 2/9 |
| 6 | 0.1s 轮询空转 | `queue.py` 无超时阻塞 get + STOP_SENTINEL；`Condition.wait` 事件驱动；stop 清理 sentinel | 轮询实验见下 + `enhanced_fifo_event_driven_and_sentinel_cleanup` |
| 7 | FIFO/RR 复制粘贴 + RR 实锤 bug | `common.py` 共享逻辑 + RR 传 list 批处理 | 代码行数 −32.2% + baseline RR 复现 TypeError / enhanced 通过 |

**补优化实验**（`benchmark/exp_optimizations.py`，mock 延迟 0.1s）：

A. 轮询消除（空闲 3 秒；`queue.get` 调用次数用类级探针计数）：

| Kernel / Scheduler | queue.get 总调用 | 空闲 3s 内调用 | 首请求耗时 (s) | stop 耗时 (s) |
|---|---|---|---|---|
| baseline / FIFO | 99 | 84 | 1.146 | 1.016 |
| enhanced / FIFO | **4** | **0** | 1.265 | **0.001** |
| enhanced / RR | **4** | **0** | **0.190** | **0.000** |
| enhanced / Priority | **4** | **0** | **0.196** | **0.001** |

说明：enhanced 四个处理线程各自阻塞在唯一一次 `q.get()` 上（4 次 = 线程数），空闲期 0 唤醒；baseline 空闲 3s 内 84 次唤醒（约 4 线程 × 10Hz 轮询）。首请求：baseline FIFO 受 1s 批处理窗口影响 1.15s；enhanced Priority/RR 事件驱动即时调度 0.19s（约 **5.9×** 更快）；enhanced FIFO 保留 1s 批处理语义故约 1.2s（对比仅隔离出轮询/停机收益）。`stop()`：baseline 需等 LLM 线程 1s sleep（1.016s），enhanced sentinel 立即唤醒（≤2ms，约 **500×**）。idle CPU 两者均低于 Windows `process_time` 15.6ms 分辨率（读数 0），故以唤醒次数为主证据。

B. RR bug vs 修复：

| Kernel | 结果 |
|---|---|
| baseline / RR | 请求超时未完成；调度线程 `TypeError: 'LLMSyscall' object is not iterable` |
| enhanced / RR | 请求成功（0.190s），无线程错误 |

C. 公平性 aging（单并发槽，占位后洪泛 20 个 prio-10 请求，1 个 prio-1 请求等待）：

| 配置 | 低优先级请求耗时 | 在它之前完成的请求数 |
|---|---|---|
| aging_rate=0 | 2.475s | 21 / 22（几乎最后） |
| aging_rate=10/s | **1.094s** | 9 / 22 |

老化使低优先级请求周转时间 **2.26×**（等待被 21 个高优先级插队 → 9 个后即被调度），实现防饿死。

D. FIFO/RR 去重：baseline 640 行（346+294）→ enhanced FIFO+RR+common 434 行，**−32.2%**。

回归确认：完成全部改动后 `verify_features.py` **11 项全 PASS**（原 7 项 + RR/aging/context/FIFO 事件驱动 4 项），并重跑一轮 mock A/B（`20261217-231749-final`）结果与之前一致（成功率 0.667→1.000、依赖违例 10→0 等）。

![图8 补优化实验：轮询消除与老化公平性](images/图8%20轮询消除与老化公平性.jpg)

### 5.8 复现

```bash
cd agentos
.venv/Scripts/python.exe benchmark/verify_features.py            # 11 项功能自检
.venv/Scripts/python.exe benchmark/run_ab.py --suite all --tasks 8 --crash-after 6
.venv/Scripts/python.exe benchmark/exp_optimizations.py          # 补优化实验 A/B/C/D
# 多轮重复 + 聚合（均值±标准差；结果在 benchmark/results/aggregate_summary.json）
.venv/Scripts/python.exe benchmark/run_ab.py --suite real --tag real2
.venv/Scripts/python.exe benchmark/run_ab.py --suite mock --tasks 8 --crash-after 6 --tag mock2
.venv/Scripts/python.exe benchmark/aggregate.py
```

> 本章 mock 表为 6 轮重复、real 表为 3 轮重复、Scalability 表为 3 轮重复的均值±标准差（样本标准差），由 `benchmark/aggregate.py` 自动汇总。

---

## 6. 与传统 OS / 裸 LLM 应用对照

| 传统 OS | 本项目 AgentOS 对应 |
|---|---|
| 进程 / PCB | Agent 任务（request_id / agent_name / 状态 / 时间戳） |
| 优先级 / EDF 调度 | PriorityScheduler 就绪堆（priority 模式 / EDF 模式） |
| 同步原语 / 依赖 | `depends_on` 阻塞表 + 完成释放（类 futex/条件变量唤醒） |
| CPU 时间配额 / cgroup | budget_group token 配额窗口 |
| 限流 / 中断重试 | 滑动窗口 RPM/TPM 节流 + 429 指数退避重试 |
| 持久化 / 崩溃恢复 | SQLite request checkpoint，重启只补做未完成请求 |
| 页缓存 / 去重 | 规范化请求 key 的精确响应缓存（跨 Agent 共享） |
| 阻塞等待 vs 忙等 | 调度链路用阻塞 `queue.get` + `Condition.wait`，消除 0.1s 空转 |
| 进程表 / 指标 | metrics JSONL（等待/周转/deadline/重试/token/缓存） |

对比"裸 LLM 应用"（无调度、无状态、无缓存）：Enhanced 在相同限流下把成功率和 deadline 达标率显著提高，崩溃后可恢复，相同问题只付一次 token。

---

## 7. 总结与不足

**完成**：在真实开源 AIOS 上实现了调度器增强（优先级/EDF/依赖/预算/aging 公平性/限流退避）、请求级 checkpoint、响应去重缓存、事件驱动阻塞等待、RR 真轮转与 bug 修复、FIFO/RR 去重与 context 快照，并用自搓 mock（6 轮）+ 真 API（3 轮）双轨 A/B benchmark 与补优化实验量化收益：mock 成功率 0.667→1.000、deadline miss 0.778→0.111、依赖违例 10→0、高优先级首步 2.645→0.468s、吞吐 4.48→6.35 rps；真 API deadline miss 0.667→0.185、依赖违例 5→0；崩溃恢复进度 0→33%、恢复阶段 LLM 调用 12→9.83；16 任务成功率 0.343→1.000；空闲唤醒 84→0 次/3s、首请求延迟 1.15→0.19s、stop 1.02s→2ms、老化防饿死 2.26×、FIFO/RR 代码 −32.2%。设计文档第 1.3 节 7 个问题已全部闭环（见 5.7 与 11 项功能自检）。

**不足与展望**：
- 去重缓存是精确匹配（语义等价改写不命中）；可扩展 embedding 近似匹配并评估误命中代价。
- checkpoint 为请求粒度（Agent 级上下文未纳入同一机制，已单独补 context 快照）。
- 真 API 每轮单组 9 请求、3 轮重复，延迟方差大（见 5.3 std），deadline 结论以受控 mock 为主。
- 未实现完整 Permission/沙箱体系（设计已明确排除）。
- 后续可将 benchmark 扩展至多轮重复取均值（AutoGenBench repetition 原则）与更大并发规模。

---

## 参考文献

1. K. Mei, Z. Li, S. Xu, et al. *AIOS: LLM Agent Operating System*. Conference on Language Modeling (COLM), 2025. arXiv:2403.16971.
2. Y. Ge, W. Hua, K. Mei, et al. *LLM as OS, Agents as Apps: Envisioning AIOS, Agents and the AIOS-Agent Ecosystem*. arXiv:2312.03815, 2023.
3. B. Rama, K. Mei, Y. Zhang. *Cerebrum (AIOS SDK): A Platform for Agent Development, Deployment, Distribution, and Discovery*. NAACL, 2025.
4. C. Ma, J. Zhang, Z. Zhu, et al. *AgentBoard: An Analytical Evaluation Board of Multi-turn LLM Agents*. NeurIPS, 2024.
5. T. Xu, L. Chen, D. Wu, et al. *CRAB: Cross-environment Agent Benchmark for Multimodal Language Model Agents*. 2024.
6. Q. Wu, G. Bansal, J. Zhang, et al. *AutoGen: Enabling Next-Gen LLM Applications via Multi-Agent Conversation*. arXiv:2308.08155, 2023.
7. R. H. Arpaci-Dusseau, A. C. Arpaci-Dusseau. *Operating Systems: Three Easy Pieces*, Ch. 7–8 (Scheduling). / A. Silberschatz, et al. *Operating System Concepts*, Ch. 5 (CPU Scheduling).
8. AIOS 源码与文档 <https://github.com/agiresearch/AIOS>（main `292d98f`）。
