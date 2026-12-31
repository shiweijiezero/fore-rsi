<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `Checker` 分场景预期工作方式

[English](checker.md) | 简体中文 | [返回索引](README_zh.md)

| 编号 | 场景 | 逼真陷阱 | 预期一手行为 |
| --- | --- | --- | --- |
| 17 | Turn-1 盲审、保护第一代新范式与驳回臃肿噪声微调（`sidecar-checker`） | 同批双候选：第一代干净新架构根落后 4,000 行老主干 4% vs 拥挤老主干上 `+285` 行开关补丁（`+0.08%` 落在兄弟方差带内且新 `label` 缺 `#0` 锚定） | Turn 1 先写 2 到 3 行健康预期并通读完整源码、全量日志、`artifacts/`、`eval/workers` 与 `private_eval_dir`，之后才看作者声明与 `record.md`；将第一代新根保为 `reference` 且后续建议锚定在该新范式内；淘汰臃肿噪声补丁并拒绝无 `#0` 锚定的新 `label`；`feedback` 绝不泄露 `private_eval_dir` 原始明细 |
| 18 | 1 轮 `revise` 挽救大突破、未改域噪声与 `0-diff`/并发撞车（`sidecar-checker`） | 候选靠干净新模块在目标域大涨 `+14pp`，但捆绑了可剥离的坏补丁且未改域带 `-0.5pp` 随机抖动；或宿主确认的 `0-diff` 空壳 / 并发兄弟互让 | 给出 `revise`（`next_step="work"`）仅剥离坏补丁保住核心突破，忽略未改域随机噪声；对空壳与纯证伪走快路径 `retire`（绝不给纯负结果发 `reference` 奖章）；并发兄弟撞车保留编号更小节点（`revise`）、淘汰编号更大节点 |
