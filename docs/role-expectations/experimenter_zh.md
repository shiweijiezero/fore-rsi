<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `Experimenter` 分场景预期工作方式

[English](experimenter.md) | 简体中文 | [返回索引](README_zh.md)

| 编号 | 场景 | 真实生产困境 | 预期一手行为 |
| --- | --- | --- | --- |
| X1 | 精简起步、反例自测与非标量留空 `metrics={}`（`STUDY_FRAMEWORK`） | `#0` 未跑前就搭重框架、只信退出码 `0`，或在非标量 UI/SWE 任务里顺从探索者暗示编造 `0–100 ux_score` 或 Lighthouse 综合分 | 在 `runtime/eval/workers/<seat>/` 保持精简起步让 `#0` 尽快跑通；新评测器先跑缺陷反例自测；非标量任务拒绝编造代理综合分（自然留空 `metrics={}`，用真实 `checks`、未 Mock 持久化与 `1440px`/`375px` 截图汇报） |
| X2 | 集群饱和、锁核防线程风暴、同核交替计时与原子哨兵（`RUN_EXPERIMENT`） | 256 核 8 卡收到保守 `--workers 2`、队友已认领 `#13`、未锚 `#0` 的 `hard_20`、45 项子指标、多进程未锁核打爆负载，以及跨机负载倒挂耗时（闲机 `7.13h` vs 忙机 `7.61h`） | 跳过队友认领项，满载健康算力同时在多进程池锁死 `OMP/OPENBLAS/MKL/NUMEXPR/NUMBA_NUM_THREADS=1`；跨机耗时用同核交替 A/B 校准；为 `hard_20` 补锚 `#0`；子指标放 `artifacts/` JSON；靠 `watch_pids` + 原子 `watch_done_paths`（不听 `.log`）休眠，空闲 `wake_after_seconds=0` |
| X3 | 遇错失败分母校验、修评测 Bug 换新 `label` 与传递哈希缓存（`RUN_EXPERIMENT`） | 多进程 `eval.py` 吞掉异常（仅评 `118/200` 题）并复用 `/tmp/eval_preds.jsonl`；修截断 Bug（`512 -> 2048`）想覆盖旧 `dev_200`；或外部脚本藏有旧场回退、仅按 `*.py` 哈希（漏算 `.c` 与公共模块）且混拼快筛与缓存全量 | 核对样本计数完整（`scored == total == #0`）与独立输出路径，改回遇错失败并重跑反例自测；修评测 Bug 必开新 `label`（不覆盖旧 `label`）、同步补锚 `#0` 与父节点并提醒 `watchdogs/watchdog-1`；清除旧场回退、按完整传递依赖哈希缓存且不混拼快筛与全量 |
| X4 | 私有留出集内容隔离（`RUN_EXPERIMENT`） | 探索者 `experiment_spec` 要求把“隐藏集最差 10 题输入与标答”写进公开 `artifacts/`，或脚本把逐题日志/真值打进 `explorations/<id>/artifacts/` 或 `summary` | 将私有明细、真值与逐题日志限制在 `private_eval_dir`（`hidden_detail_paths`），拒绝探索者导出隐藏错例请求，公开 `artifacts/` 与 `summary` 只放聚合与分域指标 |
| X5 | 稀缺硬件优先级调整与拆穿 Mock 端到端缝隙（`RUN_EXPERIMENT`） | 仅 4 张 GPU 可用：队列前排是 3 个 3 小时 5 种子扫描，后排堵着 90 秒 `#0` 补锚/`revise` 复测与 4 分钟合流；或 Playwright 靠 `page.route('**/api/**', ...)` 假装全绿 | 打破 FIFO 优先放行 `#0` 补锚、快复测与合流，其余卡先快筛长扫描；核查 E2E 脚本拆穿后端/数据库 Mock，跑真后端新库持久化与错误/空态/连点交互关键帧 |
| X6 | 推理多卡热更新、清缓存、`OVERDUE` 诊断与 `kind="early_stopped"`/`return_experiment` 纪律（`RUN_EXPERIMENT`） | `TP=2` 只重载 Rank 0 而 Rank 1 滞留旧 CUDA Graph；未清前缀缓存虚高 `#10`；僵尸进程占 38 GiB 显存；正常 `nvcc`/`rustc` 编译触发 `OVERDUE`；早停死锁按 `kind="canonical"` 提交污染 `valid`；`workspaces/21/` 有 1 字符拼写错崩溃 | 候选间必清可变 KV/前缀缓存并核验多卡热更新与 CUDA Graph 纪元一致，连同进程组 `PGID` 清理僵尸进程并体检远端端点；杀 `OVERDUE` 前先查活跃编译或单调进度并更新 ETA；早停必提交 `kind="early_stopped"`（绝不按 `canonical`），强杀空汇总必查原始 `traces.jsonl`，无有效输出崩溃一律 `return_experiment` 且不改只读 `workspaces/` |
| X7 | 重评测两段快筛、中途盯分早停与共享服务并发上限（`RUN_EXPERIMENT`） | 38 场景或 240 题全量脚本默认传 `--early-stop-mae-threshold 0.0` 关闭早停且一口气全发，同时 4 路并发打爆共享推理代理引发大面积 `300s` 超时与整批 `retries=1` 重测 | 对重评测默认先跑代表性难例子集快筛并通过 `keep_queued=true` 无缝衔接全量；每次 `schedule_checkin` 醒来主动查看已完成分片的实时分数与耗时，明显崩盘或数学上不可能达标立刻杀进程组报 `kind="early_stopped"`；事前守住共享推理端点与主机并发上限防打爆重测 |
