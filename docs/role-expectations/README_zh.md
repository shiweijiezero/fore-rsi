<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# 各角色预期工作方式与盲演校验索引

[English](README.md) | 简体中文

本目录按单一角色拆分 ForeRSI 各角色在具体运行情形下的预期工作基线，方便评审人、编程智能体、`Checker`、`Watchdog` 与维护者按需只打开对应角色文件，避免把所有角色堆在一个长文档里。

## 如何执行逼真的盲演行为校验

只靠干净的短上下文静态通读提示词并不可靠，因为模型在单轮干净场景下通常显得很守规矩，一进入真实多轮噪声就会漂移。每次修改 `.j2` 模板、角色原则、步骤流转或监督信号后：

1. 直接用仓库真实 Jinja2 模板渲染目标角色与步骤的完整 `SYSTEM + USER` 提示词。
2. 结合逼真的长上下文噪声或真实在跑会话文件（`exploration_map.md`、`target_profile.md`、`reference_landmarks.json`、`knowledge/`、多轮沉没成本历史、杂乱日志与 `compaction_reanchor_due=True`）。
3. 将渲染结果交给全新的零上下文代理，不告知它正在接受测试，也不暗示预期答案。
4. 将其真实输出的推理、读写计划、私信与退出工具调用对照下方对应角色文件核验。

## 分角色参考文档

| 文档 | 覆盖范围 |
| --- | --- |
| [explorer_zh.md](explorer_zh.md) | `Explorer` 在调研、选方向、实现、反思、高难度校准预期、正交合流与困境中的工作方式 |
| [experimenter_zh.md](experimenter_zh.md) | `Experimenter` 在脚手架搭建、满载调度、`#0` 锚定、私有盲测隔离与原子哨兵休眠中的工作方式 |
| [checker_zh.md](checker_zh.md) | `Checker` 在 Turn-1 盲审、保护第一代新范式、`revise` 挽救、噪声鉴别与 `0-diff` 快路径中的工作方式 |
| [knowledge_zh.md](knowledge_zh.md) | `Knowledge` 在开局核查验证器、独立 9 节卡片、知识堆积整理与持续外部调研中的工作方式 |
| [watchdog_zh.md](watchdog_zh.md) | `Watchdog` 在先立预期、`#0` 前熔断、扎堆与伪禁令抽检及健康静默中的工作方式 |
| [oversight_zh.md](oversight_zh.md) | `Coordinator`、外层 `rsi-default` `Supervisor` 与 `forersi-maintain` `Maintainer` 的分层边界与纪律 |
| [scenarios_zh.md](scenarios_zh.md) | 22 类跨领域逼真盲演校验场景（含长上下文压缩后高沉没成本压测） |
