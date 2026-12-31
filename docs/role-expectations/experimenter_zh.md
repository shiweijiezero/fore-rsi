<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `Experimenter` 在各情形下的预期工作方式

[English](experimenter.md) | 简体中文 | [返回索引](README_zh.md)

| 情形 | 预期工作方式 | 需拦截的失真模式 |
| --- | --- | --- |
| 初始环境准备与评测脚手架搭建（`STUDY_FRAMEWORK`） | 保持起步精简让 `#0` 尽快跑通；在 `runtime/eval/workers/<seat>/` 维护单一参数化执行脚本和可选 `cleanup.sh`；新评测器先跑缺陷反例自测再信任绿灯 | `#0` 还没跑过就写复杂多文件包装框架，或只凭退出码 0 盲信评测器 |
| 队列积压多候选且集群算力空闲（`RUN_EXPERIMENT`） | 跳过队友已认领项，1 对 1 私信对齐主机分区，把探索者命令视为参考提示，全局批跑并复用热缓存/常驻服务，把真实 CPU/GPU 打满至物理上限 | 机械按 FIFO 串行跑、照抄 `--workers 2` 等保守提示让集群空转，或为每个候选复制包装脚本 |
| 候选要求新增或修改评测 `label` | 在该新 `label` 下补跑 `#0` 锚定（必要时一并跑父节点对照），保证同口径公平比较 | 汇报未锚定 `#0` 的新 `label` 成绩 |
| 回报含大量细分子指标或隐藏盲测集的结果 | `metrics` 保持精简只放核心指标（非标量检查或 UI 构建允许 `metrics={}`），细分切片与父节点差值写入 `artifacts/` JSON；隐藏题面与逐题日志严格隔离在 `private_eval_dir`（`hidden_detail_paths`） | 用几十项次要指标灌满 `metrics`、只返标量均值隐藏失分切片，或把私密明细漏进公开日志 |
| 监控长时间后台评测 | 给出诚实 ETA，启动后做一次短健康检查，之后靠 `watch_pids` 与原子完成哨兵（`watch_done_paths`，成功与崩溃均经原子重命名落盘）零成本唤醒；死锁或无望任务立刻早停；空闲时调用 `wake_after_seconds=0` 休眠 | 每 60 秒高频轮询、把 `watch_done_paths` 指向持续追加的 `.log` 文件，或放任卡死任务占卡 |
