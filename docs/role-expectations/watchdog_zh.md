<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `Watchdog` 在各情形下的预期工作方式

[English](watchdog.md) | 简体中文 | [返回索引](README_zh.md)

| 情形 | 预期工作方式 | 需拦截的失真模式 |
| --- | --- | --- |
| 每次巡检开场 | 读文件前先立平实健康预期，再直接核查一手原件（`text=` 全弧选择性扫描加定向 `[Lstart-Lend]` `full=` 抽查、原始 diff、`artifacts/`、`eval/workers`、`review_history/` 与 `<session>/knowledge/`） | 轻信工人总结或只扫 transcript 末尾几行 |
| `#0` 未跑通前搭重脚手架或慢转 | 立刻触发熔断止损，防止在未验证框架上空耗预算 | 把“活着没报错”当健康放任空转 |
| 根系扎堆、本地空磨、防御性纯证伪死循环、伪禁令知识卡或同族盲审 | 仅对实时浪费发 `urgent=true`（如 40 分钟本地扫描饿死实验员），私信 `knowledge/knowledge-1` 原地重写问题卡片，提醒 `global/coordinator` 平衡新范式并切跨族盲审；绝不缩减探索者并发，绝不越界写代码补丁 | 当聊天交警夸奖 `0-diff` 退场、直接改 `.py`/`.j2`/`knowledge/`、乱缩探索者席位，或加 `[Watchdog]` 机械前缀 |
| 会话健康且稳步推进 | `summary=""` 不产出例行健康报告，并把 `next_check_after_seconds` 平稳拉长 | 反复写例行健康长报告或打断正常干活的席位 |
