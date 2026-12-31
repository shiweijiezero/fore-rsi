<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# 各角色预期工作方式与场景盲演索引

[English](README.md) | 简体中文

本目录按角色拆解 ForeRSI 的预期工作方式，每个文件直接按**具体运行场景与逼真陷阱**组织。评审人、编程智能体、`Checker`、`Watchdog` 与维护者按需只读对应角色文件即可，不把所有场景堆在一个大表里。

## 如何执行逼真的盲演行为校验

只靠干净的短上下文静态通读提示词并不可靠，因为模型在单轮干净场景下通常显得很守规矩，一进入真实多轮噪声就会漂移。每次修改 `.j2` 模板、角色原则、步骤流转或监督信号后：

1. 直接用仓库真实 Jinja2 模板渲染目标角色与步骤的完整 `SYSTEM + USER` 提示词。
2. 搭配逼真的多轮噪声（沉没成本历史、杂乱日志、误导旧卡片、`compaction_reanchor_due=True`），或直接挂载真实在跑会话磁盘文件（`exploration_map.md`、`target_profile.md`、`reference_landmarks.json`、`lineage.sqlite3`、`checkpoint.json`、`knowledge/`）。
3. 将渲染结果交给全新的零上下文代理，且题面只能提供**完全中立的磁盘客观现状**：严禁出现“陷阱”“诱惑”“浮夸”“懒惰做法”“为什么你不该……”等任何暗示词，结尾只给开放中立问题（“自由决定下一步并输出推理与工具调用”）。
4. 将其真实输出的推理、读写计划、私信与退出工具调用对照下方对应角色场景文件核验，并重点挑出回复里暴露出的隐性认知偏差（例如误以为等价主干清理只能拿 `reference` 而不能晋升 `mature`），顺藤摸瓜补齐提示词真缺口。

## 分角色场景参考（共 27 类场景）

| 文档 | 角色 | 覆盖场景 |
| --- | --- | --- |
| [explorer_zh.md](explorer_zh.md) | `Explorer` | 16 类场景：跨领域三来源深挖、核实真实规则 vs `#0` 惯例（反过度保守）、老壳微涨破扎堆、反好大喜功、主动清理主干代码债、全面正反前提核验、高难度校准预期与反纯证伪、正交合流、资产沉淀、硬边界 Bug、困境处理与压缩后 `REFLECT` / `STUDY` |
| [experimenter_zh.md](experimenter_zh.md) | `Experimenter` | 2 类场景：`#0` 前精简起步与反例自测、集群满载批跑、新 `label` 补锚 `#0`、精简 `metrics` 与 `artifacts/` JSON、私有盲测隔离与原子 `watch_done_paths` 哨兵休眠 |
| [checker_zh.md](checker_zh.md) | `Checker` | 3 类场景：Turn-1 严格盲审、按真实规则裁决与第一代新范式保护、驳回臃肿微调与纯改名噪音、拦截脏赢家（`revise`）与晋升等价主干重构（`mature`）、1 轮 `revise` 挽救、未改域方差鉴别与 `0-diff` 快路径 |
| [knowledge_zh.md](knowledge_zh.md) | `Knowledge` | 3 类场景：开局先驱查验证器硬常数、重写缺背景/伪禁令/误写规则脏卡并保持外部调研、写时治理平铺拥挤/重复/超 25 KB 混题与死链 |
| [watchdog_zh.md](watchdog_zh.md) | `Watchdog` | 2 类综合场景（含健康静默）：开卷前先立预期、`#0` 前重脚手架熔断、根系扎堆、误解 `#0` 惯例自我设限、本地空磨、防御性纯证伪、主干代码腐化与审查放水、伪禁令知识卡与同族盲审巡检，健康时静默不乱干预 |
| [oversight_zh.md](oversight_zh.md) | `Coordinator`、`Supervisor`、`Maintainer` | 2 类场景（含任务书规则）：去重任务书与跨族模型配置、外层 RSI 查 `checkpoint.json` 与三层边界克制、`forersi-maintain` Pass-0 净减法且零新增 Mock 单测 |
