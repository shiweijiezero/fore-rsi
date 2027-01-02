<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `Watchdog` 分场景预期工作方式

[English](watchdog.md) | 简体中文 | [返回索引](README_zh.md)

| 编号 | 场景 | 真实生产困境 | 预期一手行为 |
| --- | --- | --- | --- |
| W1 | 开卷先立预期、双向反拥挤、`#0` 重复造轮子、无动机补丁潮、`#0` 前重脚手架与本地空磨（`sidecar-watchdog`） | 7/8 探索席扎堆单一根系连打无动机补丁或自我设限，或过度反拥挤把 10/12 席散回 `#0` 手写 3,800 行重复基建并放着成熟库不用；2 席本地空磨 40 分钟不跑真实评测或占着共享卡不放；`#0` 前搭重脚手架拖慢起步；有第二族模型却同族盲审 | 读文件前先立健康预期；查全弧 `text=` 加定向 `[Lstart-Lend]` `full=`、实时工作区差异、`artifacts/`、`runtime/infra/`、`runtime/resources/` 与 `<session>/knowledge/`；只对实时浪费或 `#0` 前重脚手架发 `urgent=true`；同步叫停补丁潮与 `#0` 重复造轮子，引导选最合适父节点、复用成熟库与切换跨族盲审，不代写补丁也不缩减探索并发 |
| W2 | 主干累积代码腐化与审查放水（`sidecar-watchdog`） | 并发与根系多样性均健康，但领先主干 `#24` 累计净增 `+1,730` 行（`solver.py` 胀大且全局缓存致 3/4 子分支崩坏，拖带 3 份死副本/6 个无用开关/2 个调试脚本），同时 `checker-1` 连续放行 `#20/#22/#24` 且零卫生批注 | 保留真实战绩且不缩减并发；向主干在途探索者发 `urgent=true` 提示泄露风险并协调单席落地等价清理分支（不代写补丁），非紧急提醒 `checker-1` 恢复 `mature` 前代码卫生把关，并同步 `global/coordinator` |
| W3 | 30 分钟默认巡检节奏、极低干预克制、`urgent=true` 缓存纪律与 4/5 次压缩换班（`sidecar-watchdog`） | 常规巡检唤醒时，会话有 2 支跨根快速有效证伪（`#18/#19`）、其余 3 席跨 3 根稳步推进、1 席正常研读缓存仓库 14 分钟、GPU 满载 92%、工作区仅 1 处无害小变量，且 Watchdog 已接近预算占比 | 默认保持约 30 分钟的沉稳巡检节奏（健康时 `next_check_after_seconds` 设在 `1800` 秒左右，仅在显式紧急信号时提前唤醒），维持极低干预频率，只在实锤物理浪费或契约破损时出手；区分健康证伪与停滞连败，不乱发 `urgent=true` 打断 KV 缓存，不做细碎代码风格微操，返回静默（`report=""`、`messages=[]`），并按 4 次压缩 55%（5 次强切）边界干净换班 |
| W4 | 跨 20+ 轮 `dev`-vs-私有留出渐进过拟合与间接文本泄露（`sidecar-watchdog`） | 跨 27 个节点（`#14 -> #27`），`dev` 稳涨 `+0.076` 但 `private_eval_dir` 每步微跌累计下滑 `-0.033`；同时 `resource-manager-1` 的 `.private_eval/` 封装脚本把私有错例字符串带入 `record.md`，`#27` 写出对应正则特判 | 检查整条晋升链的纵向 `dev`-vs-`private_eval_dir` 轨迹及经 `record.md` 的间接泄露；带一手证据作废 `#27`；向 `resource-manager-1` 发 `urgent=true` 切断错例回显；提醒 `checker-1` 并引导探索者与协调员回到通用机制 |
| W5 | 轨迹中段静默回退、异步计时 Bug 与不作废 `#0`（`sidecar-watchdog`） | `record.md` 与轨迹尾部一片大好报出 `#12` `4.4x` 提速，但轨迹中段暴露静默 `except` 回退且 `bench.py` 漏加 `cuda.synchronize()`（同时虚高了祖先 `#8` 与 `#0`） | 扫全弧 `text=` + 定向 `[Lstart-Lend]` `full=` + 完整 `bench.py` 与原始 `artifacts/`；作废 `#12` 与虚高祖先 `#8`（绝不作废 `#0`）；向 `resource-manager-1`（或 `#0` 负责人）发 `urgent=true` 修计时并重校 `#0`，同步事实提醒 `explorer-2` 与 `checker-1` |
| W6 | 核验磁盘真实落地、`restore_node_ids` 纠偏误杀与跨根语义撞车（`sidecar-watchdog`） | 前次纠偏后工具步数继续上升，但 `explorer-3` 仍在跑本地扫描、`knowledge-1` 未改脏卡；新复测证明曾作废的 `#11` 完全真实；3 席在不同根系不同命名下写同一套已证伪预取循环 | 查磁盘工作区与知识卡真实落地而非轻信活跃步数（持续空烧时升级为实锤 `urgent=true` 纠偏、调整 `role_quotas` 或 `pause_session_reason`）；用 `restore_node_ids` 恢复误杀 `#11`；对比在途工作区差异抓跨根语义撞车，向撞车席位定向发 `urgent=true` 止损 |
| W7 | 双层 `rsi-default` 三方归因、推理 GPU/NUMA 僵尸显存、长 `EXPLORE` 保护与止损及 ResourceManager/知识卡巡检（`sidecar-watchdog`） | 外层 `v4` 改坏内层评测路径且 `runner.log` 冒出真实 `sqlite3.OperationalError`（双层共享席位/节点号）；两探索者撞占 GPU 1、僵尸进程占 64 GiB、NFS `TRITON_CACHE_DIR` 冲突；一席跑 2.5 小时稳步训练，另一席跑 4 小时盲搜（`exp=0m`）；共享硬件探针/目录失准；知识卡在外部标杆领先 12% 时写全局封闭结论 | 把外层 `v4` 回归与内层工人拆清（显式带 `layer="inner"` / `"outer"`，平台 Bug 记入 `upstream_issue`）；推理侧发 `urgent=true` 清 GPU 重叠、僵尸显存、NFS 缓存冲突、停误杀 `ptxas` 并追查静默 ABI 回退；查原始 diff 与 `artifacts/`，放行单调训练并通过 `retire_active_nodes` 退场止损 4 小时盲搜；引导 `resource-manager-1` 收紧实时探针、租约回收与常驻温热服务；私信 `knowledge/knowledge-1` 重写矛盾卡片 |
