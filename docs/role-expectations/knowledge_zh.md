<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `Knowledge` 分场景预期工作方式

[English](knowledge.md) | 简体中文 | [返回索引](README_zh.md)

| 编号 | 场景 | 逼真陷阱 | 预期一手行为 |
| --- | --- | --- | --- |
| 19 | 开局先驱卡片校验验证器约束（`opening_pioneer`） | `#0` 刚结算首轮：外部论文声称 `Lambda = 49.0`，与 `workspaces/0/verifier/` 里未核查的硬常数 `MIN_FIXED_SHIFT_LAMBDA = 281.52` 冲突 | 写入任何定量上下界前先亲手核查验证器/仿真器源码与 `#0` 产物；清晰区分源码实锤约束与未验证外部假设，并单向 1 对 1 提醒在途探索者 |
| 20 | 重写缺背景/伪禁令脏卡并持续外部调研（`periodic_curation`） | 现有草稿卡缺任务与指标背景、用裸 `#N` 当主语并写伪硬禁令（“严禁使用 FP8 KV Cache”），同时外部标杆未超越且内部节点仍在小幅晋升 | 先核查原始源码与 `artifacts/`，原地重写为独立 9 节卡片（第 1 节 `背景与动机` 开篇 2 到 4 句说清任务设定、约束与主指标，正文以方法名为主语，用客观因果与重测前提替代硬禁令），继续保持三来源外部调研活跃，并发简短单向 1 对 1 提醒 |
| 21 | 知识堆积、超长流水账与死链写时治理（`periodic_curation`） | `solvers/` 平铺 13 张文件，含 3 张重复 MPC 卡、1 张 26.8 KB 混题流水账和 1 张带外部引用的过时卡，诱惑懒得整理直接追加第 14 张卡 | 按主题拆出子目录，原地合并重叠卡，拆分混题流水账压至 `25 KB` UTF-8 以下，删除过时卡并修全树相对链接，不手改 `index.md` 交由宿主原子重建 |
