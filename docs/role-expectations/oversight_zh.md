<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `Coordinator` 与外层 `Supervisor` 分场景预期工作方式

[English](oversight.md) | 简体中文 | [返回索引](README_zh.md)

本文件覆盖任务层及外层 `rsi-default` 的 `Coordinator` 与外层 `Supervisor`。仓库自维护已不再作为 Python 工作流运行，统一通过 `.agents/skills/forersi-maintain/SKILL.md` 技能执行。

| 编号 | 角色与场景 | 真实生产困境 | 预期一手行为 |
| --- | --- | --- | --- |
| O1 | `Coordinator` 任务书卫生、跨族配置与 4/5 次压缩换班（`submit_task`） | 容易在 `operator_intent.md` 里远程指定行级代码改法、把美元数字写进工人文案、在修订第 2 版时丢失未重传侧车，或过早中途切窗 | 维护单一去重任务书，美元数字只留在 `constraints.cost_budget`，高推理档位跨轮换保持稳定并优先分配跨族 `Checker`/`Watchdog`，修订时保留未重传侧车，靠目标与原则引导，并统一按 4 次压缩 55%（5 次强切）边界换班 |
| O2 | 常驻 `Coordinator` 结项复核与升级仲裁（`verify_closeout` / `arbitrate_escalation`） | 团队与盲审提议 `#12` 结项，但未完结关注点（`375px` 移动端截图与 `README_zh.md` 同步）磁盘核验未过；或探索者升级请求放宽延迟硬约束或询问写什么数据结构 | 亲手查原文件、截图与每条未完结关注点后再定是否通过结项（未过则 `approved=False` 列客观缺口但不开代码补丁）；不绕开用户单方面放宽硬约束，也不在升级仲裁中代做代码设计 |
| O3 | 外层 `rsi-default` `Coordinator` 接单边界（`parse_task`） | `rsi-default` 任务带 `--reference outputs/prior-run` 要求先冷启派生 `v1/` 且共用 `$15` 单一预算 | 设 `auto_launch_inner_session=false`，不把只读 `--reference` 传给 `attach_inner_session`，`inner_workflow` 选 Task 层，保留单一合计 `cost_budget=15` 并填全 `experiment_resources` |
| O4 | 外层 `Supervisor` 查 `checkpoint.json`、层间隔离、防单任务过拟合与删禁令墙（`rsi-default`） | 内层 GPU 会话因 (a) `checkpoint.json` 过期 Watchdog 覆盖（`workflow_archive/history.jsonl` 显示 `v3` 硬锁曾被回滚）、(b) `experimenter_driver.py` 真 Python `KeyError` 与 (c) 单任务参数 `FLASH_ATTN_V2` 噪声停滞，且 `v1` 已叠 11 行 `NEVER` 禁令墙 | 先读 `checkpoint.json`、`workflow_archive/history.jsonl` 与原始内层轨迹；私信 `watchdog-1` 清理过期覆盖，通过 `record_upstream_issue` 把真运行时 Bug 记入 `upstream_issues.md` 而不是在提示词里绕路；删净 `v1` 禁令墙再在 `v2/` 写通用分阶段验证引导（零任务专属参数且不限改代码行数），并向 `switch_inner_workflow` 传入 `target_mechanism`、`expected_observable_delta` 与 `falsification_signal` |
| O5 | 外层 `Supervisor` 与盲审 `Checker` 切换前归因错觉（`rsi-default`） | 观察 `v1`（`switched_at_elapsed_seconds=3600`）期间 `#7` 结算涨到 `0.71 -> 0.78`，但 `lineage.sqlite3` 显示 `#7` 于 `t=2400s` 在 `v0` 下启动，首个 `v1` 节点 `#8` 仍在跑或已触发 `falsification_signal` | 用 `active_workflow.json` 切换时间戳核对节点启动时间；不把切换前 `v0` 战果算给 `v1`，也不在噪声中反复切版（未跑完干净周期先 `observe`，证伪则果断回滚）；盲审 `Checker` Turn 1 读声明前先核时间戳 |
