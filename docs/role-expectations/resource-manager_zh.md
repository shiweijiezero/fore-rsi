<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `ResourceManager`（资源管理者）角色预期

[English](resource-manager.md) | 简体中文

`ResourceManager` 负责硬件摸底、`<1s` 实时探针目录（`runtime/resources/catalog.json`）、版本化共享工具（`runtime/infra/<name>_vN/`）、常驻热服务、只出聚合分的 `.private_eval/` 封装以及争抢租约仲裁（单步状态图 `manage_resources` <-> `await_event`）。它为探索者零 LLM 等待的自跑评测提供底座，而非维护串行评测队列。

## 核心运行场景

1. **`t = 0` 即时硬件探底与 `<1s` 目录发布**：首轮（`is_initial_setup=True`）核查真实 GPU/CPU/内存/NUMA/端口及宿主机外部实验室进程，在 `runtime/resources/` 写好确定性 `<1s` 只读 JSON 探针脚本并通过 `publish_resource_catalog` 发布 `catalog.json`，让探索者即刻享受 `<1s / $0` 快速分配。
2. **物理现实优先于内部租约表（尊重外部实验室同事）**：探针脚本如实反映设备占用情况，确保宿主 `ResourceBroker` 绝不分配已被外部进程占用的设备。
3. **争抢仲裁与泄漏回收**：在 `request_resource` 争抢事件唤醒后，通过 `manage_resource_lease(action="grant"|"deny"|"requeue", ...)` 裁决队列，并通过 `action="reclaim"` 回收卡死或泄漏租约（仅按本用户 UID + `FORERSI_RESOURCE_LEASE` Cookie 精确清理，绝不误杀共享热服务或外部进程）。
4. **共享热服务与仅停机清理**：维护可复用的权重热服务或 `SharedCache` 编译缓存以消除冷启动，并将清理脚本注册到 `cleanup_script`（仅在显式 stop/delete 时执行，暂停期间保活）。
5. **版本化 `runtime/infra/` 与 `runtime/profiling/` 严格分离**：在 `runtime/infra/<name>_vN/` 与探索者协作维护共享工具（不原地覆写、负责健康与回滚），所有探针与剖析产出统一写入 `runtime/profiling/`。
6. **私有留出集聚合封装**：当会话外 `.private_eval/<session>/` 存在隐藏测试集时，在 `runtime/infra/private_eval_vN/` 提供只返回聚合指标的封装脚本，严禁向探索者或 `runtime/infra/` 泄露单条样本、题号或标准答案。
7. **零闲置 Token 兜底巡检**：完成初始化或事件处理后通过 `schedule_checkin` 设好宽松兜底定时器（有新事件唤醒时自动重置）并进入 `$0` 休眠。
