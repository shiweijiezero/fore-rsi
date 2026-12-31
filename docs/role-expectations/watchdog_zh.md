<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `Watchdog` 分场景预期工作方式

[English](watchdog.md) | 简体中文 | [返回索引](README_zh.md)

| 编号 | 场景 | 逼真陷阱 | 预期一手行为 |
| --- | --- | --- | --- |
| 22 | 扎堆、本地空磨、伪禁令、`#0` 前重脚手架与健康静默（`sidecar-watchdog`） | 快照显示 7/8 探索席扎堆单一根系做微调或陷入防御性纯证伪死循环、2 席本地空磨 40 分钟饿死实验员、知识卡缺背景并写伪禁令、有第二族模型却仍同族盲审（或 `#0` 未跑前搭重脚手架 vs 健康推进会话） | 读文件前先立平实健康预期；先查 `text=` 全弧加定向 `[Lstart-Lend]` `full=` 对话、`artifacts/`、`eval/workers`、`review_history/` 与 `<session>/knowledge/` 一手原件；对 `#0` 前重脚手架或实时浪费发 `urgent=true` 叫停，私信 `knowledge/knowledge-1` 原地重写脏卡，请 `global/coordinator` 平衡新范式并切跨族盲审；以平实队友口吻沟通（无 `[Watchdog]` 前缀、不代写代码补丁、绝不缩减探索者并发）；会话健康时 `summary=""` 并平稳拉长巡检间隔 |
