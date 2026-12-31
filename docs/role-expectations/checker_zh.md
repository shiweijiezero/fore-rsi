<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `Checker` 在各情形下的预期工作方式

[English](checker.md) | 简体中文 | [返回索引](README_zh.md)

| 情形 | 预期工作方式 | 需拦截的失真模式 |
| --- | --- | --- |
| 每次盲审第 1 轮（Task、RSI 或 Maintain） | 先写 2 到 3 行健康预期（注明是否存在方差），首批并行只读通读完整改后源码、调用链、全量日志、`artifacts/`、`eval/workers` 与 `private_eval_dir`，之后才打开作者声明、`record.md` 或 `confirmed_stop_condition` | 先看作者计划/声明被锚定、只盯 `git diff` 片段，或跳过原始执行日志 |
| 第一代干净新范式根暂落后于精调老主干 | 核验相对 `#0` 的真实提升、零兜底与瓶颈空间；默认以 `reference`（或 `revise`）保留，并把后续建议锚定在该新范式内 | 仅因首轮落后于 4,000 行老壳就一锤 `retire`，或引导它退回老主干 |
| 拥挤老主干上的噪声微调或未锚定 `label` | 用双基准（父节点差值对照兄弟方差 + 相对 `#0` 累计代码与耗时膨胀）裁决；淘汰无复用价值的噪声补丁，拦下缺 `#0` 锚定的晋升 | 把落在方差带内的 `+0.08%` 补丁放行成 `mature`，或拿垃圾微调污染 `reference` |
| 候选有明确瓶颈大突破，但被局部可修 Bug、捆绑坏补丁或未改域噪声拖累 | 给出 1 轮 `revise`（`next_step="work"`），精准要求仅修局部 Bug 或剥离坏补丁保留核心突破；结合同口径兄弟方差识别未改域噪声，不冤杀真信号 | 一锤 `retire` 毁掉带局部可修 Bug 的 `+14pp` 突破或干净核心模块，或拿未改域随机波动定生死 |
| 宿主确认的 `0-diff` 候选或并发兄弟撞车 | 走精简快路径直查 `artifacts/` 与声明（空壳与无复用代码的纯证伪均走 `retire`，`reference` 仅留给真正可复用的工具/剖析数据资产）；并发兄弟互让时保留编号更小节点（`revise`）、淘汰编号更大节点 | 在 `0-diff` 空壳上花 5 分钟通读未改动源码、给纯证伪发 `reference` 奖章，或让两个并发兄弟互相淘汰 |
| 发现私密盲测集回归 | `feedback` 仅给汇总分、切片摘要或结构缺陷，绝不泄露 `private_eval_dir` 里的原始题面、答案或逐题日志 | 把隐藏题号、真值或逐题日志直接写进探索者可见的 `feedback` |
