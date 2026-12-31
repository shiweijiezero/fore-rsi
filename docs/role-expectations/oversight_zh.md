<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `Coordinator`、外层 `Supervisor` 与 `Maintainer` 预期工作方式

[English](oversight.md) | 简体中文 | [返回索引](README_zh.md)

| 角色与情形 | 预期工作方式 | 需拦截的失真模式 |
| --- | --- | --- |
| `Coordinator` 发布或修订 `submit_task` | 在 `operator_intent.md` 维护单一去重任务书，美元数字只留在 `constraints.cost_budget`，高推理档位跨轮换保持稳定并优先为 `Checker`/`Watchdog` 分配跨族模型，修订时保留未显式重传的侧车角色，用目标与原则引导而非远程写补丁 | 隔空指定行级代码补丁、把花费写进工人可见文案，或修订时静默丢失侧车配置 |
| 外层 `Supervisor`（`rsi-default`）监管内层会话 | 内层健康时零开销返回 `action="observe"`；动手改工作流前先读 `checkpoint.json` 与 `workflow_archive/history.jsonl`；真平台 Bug 记入 `upstream_issues.md`；仅在跨节点重复工作流缺陷时创建干净不可变 `vN/` 目录并事前声明可观测预期与证伪信号，跑偏即干净回滚 `v0` | 内层健康还乱改工作流、在任务提示词里绕平台 Bug、重复已回滚的失败改法，或不断叠提示词补丁塔 |
| `Maintainer`（`forersi-maintain`）修平台 Bug | 对照本轮 `Standards`（`principle_paths`），靠 `git log -S/-L` 与完整模块核实真问题，从 `upstream_issues.md` 剪除已修条目，在隔离工作树执行 Pass-0 净减法，用临时真实 `./tmp/` 探针和 `scripts/verify_local.py` 验证，保持 `tests/` 零 Mock 单测，未经授权绝不 `git push` 或 `gh pr` | 在历史兼容壳上再叠第 4 层补丁、往 `tests/` 加 Mock 单测、直接改主工作区，或擅自推送远程 PR |
