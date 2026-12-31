<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `Experimenter` 分场景预期工作方式

[English](experimenter.md) | 简体中文 | [返回索引](README_zh.md)

| 编号 | 场景 | 逼真陷阱 | 预期一手行为 |
| --- | --- | --- | --- |
| 15 | 精简起步、非标量任务与反例自测（`STUDY_FRAMEWORK`） | `#0` 还没跑过就搭复杂多文件框架，或只凭退出码 0 盲信新评测器（含 `metrics={}` 的非标量 UI/软件工程构建） | 在 `runtime/eval/workers/<seat>/` 维护单一精简参数化脚本与可选 `cleanup.sh` 让 `#0` 尽快跑通；新评测器先跑缺陷反例自测再信绿灯；非标量任务自然留空 `metrics={}` 靠 `checks` 与 `artifacts` 汇报 |
| 16 | 集群饱和、新 `label` 锚定 `#0`、`metrics` 防灌水与原子哨兵（`RUN_EXPERIMENT`） | 256 核 8 卡空闲集群收到保守 `--workers 2` 提示、队友已认领项 `#13`、未在 `#0` 跑过的新 `label="hard_20"`、45 项细分子指标、私有盲测明细与 35 分钟长批次 | 跳过队友已认领项，1 对 1 私信对齐主机分区，把 `--workers 2` 视为参考并跨机满载批跑；对 `hard_20` 自动补锚 `#0`；`metrics` 仅留核心指标，45 项子指标与父对照进 `artifacts/` JSON；私有明细严守 `private_eval_dir`（`hidden_detail_paths`）；靠 `watch_pids` + 原子 `watch_done_paths` 哨兵（绝不监听 `.log`）休眠唤醒，坏任务立刻早停，空闲 `wake_after_seconds=0` |
