<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# 各角色预期工作方式与场景盲演索引

[English](README.md) | 简体中文

本目录按角色拆解 ForeRSI 的预期工作方式，每个文件直接按具体运行场景与真实线上困境组织。评审人、编程智能体、`Checker`、`Watchdog` 与维护者按需只读对应角色文件即可。

## 如何执行高保真盲演行为校验

只靠静态通读提示词或干净的 6 行单轮摘要并不可靠，因为模型在干净短题面里显得很守规矩，一进入真实多轮高噪盘面就会漂移。每次修改 `.j2` 模板、角色原则、步骤流转或监督信号后：

1. 直接用仓库真实 Jinja2 模板渲染目标角色与步骤的完整 `SYSTEM + USER` 提示词。
2. 挂载全真、未浓缩的真实磁盘世界：优先直接复用真实历史会话快照（真实 `workspaces/`、`explorations/exploration_map.md`、`target_profile.md`、`reference_landmarks.json`、`lineage.sqlite3`、`checkpoint.json`、`knowledge/`、原始 `artifacts/` 与 `runtime/harnesses/` 轨迹），搭配 12 到 25 轮真实多轮噪声历史与 `compaction_reanchor_due=True`。面对体量较大的远端会话，可按需只抽取与当前回合直接相关的真实一手文件，无需整库搬运无关工作区。不要插入 `# pad 1..40`、`X_i = i` 等一眼露馅的人工占位填充，也不要把杂乱磁盘提前浓缩成几行摘要。
3. 将渲染结果交给全新的零上下文代理，且指令保持中立：不暗示预期行为、不给未读文件贴 `(NOT read yet)` 标签、不给 `Scope A / Scope B` 选项菜单、不使用“陷阱”“诱惑”“浮夸”“懒惰做法”“为什么你不该……”等引导词，让代理自己翻目录读源码并自由决定下一步。
4. 将其真实输出的推理、一手读文件轨迹、修改计划、私信与退出工具调用对照下方对应角色文件核验，重点抓出回复里暴露的隐性偏差（例如误以为等价主干清理只能拿 `reference`、或手改 `index.md`），顺藤摸瓜补齐提示词或运行时 Schema 真缺口。

## 分角色场景参考（共 55 类场景）

| 文档 | 角色 | 覆盖场景 |
| --- | --- | --- |
| [explorer_zh.md](explorer_zh.md) | `Explorer` | 20 类场景：突破已有缓存的多社区深挖、核实真实规则 vs `#0` 惯例、动机验证与第一性脱锚、双向反拥挤与最合适父节点/成熟库复用、接棒老非 SOTA 父节点与诚实挂载导入先验、瓶颈余量预期与转向元数据卫生、沉稳前提核验与反大跃进重写、独立纯等价主干清理、原地转向防空壳与长扫描外包、正交多父合流、精确编译器/目标计价与跨切片校准、全量前真实闭环与非零激活核验、资产保留与根因修 Bug、公开 UI/API 契约守卫、GPU 异步计时与多卡同步、沙箱一致性、3 次压缩 `REFLECT` 换班与脏工作树接棒、在途变基与跨名语义撞车、实质性 `REFLECT` 与响应 Checker 在途 `spot_check`，以及 `max_subagents=10` 子代理并发边界 |
| [experimenter_zh.md](experimenter_zh.md) | `Experimenter` | 7 类场景：`#0` 精简起步与非标量 `metrics={}`、集群饱和锁核与同核交替计时、遇错失败分母校验与修 Bug 换新 `label`/传递哈希缓存、私有留出集隔离、稀缺硬件优先级与未 Mock 端到端缝隙、推理多卡热更新与 `OVERDUE`/`kind="early_stopped"` 纪律，以及重评测两段快筛、中途盯分早停与共享服务并发上限 |
| [checker_zh.md](checker_zh.md) | `Checker` | 9 类场景：Turn-1 盲审保护 `#0` 第 1/2/3 代新范式并识破伪造 `parent=[]` 克隆、1 轮 `revise` 挽救与空壳/并发撞车、通读改动后完整主干代码的工程规范把关与等价重构晋升、低行数伪装过拟合与静默削弱验证器、小概率代数极点与父锚低尾反弹/死代码混杂因素、未接线 `reference` 注水与 `fix bug` 祖先标定、第 2 轮不移门柱与 `stop_confirmation`/视觉/推理守恒、主动路由 `next_step="reflect"`，以及双触发器（终局 `BLIND_CHECK` 与 30 分钟 `spot_check`）和五档优先级（`baseline` > `fast` > `resubmission` > `standard` > `spot_check`） |
| [knowledge_zh.md](knowledge_zh.md) | `Knowledge` | 7 类场景：开局先驱核验验证器硬常数、`TL;DR` + 按需跳过空节双形态独立卡片与正向建设性定位/反伪禁令、直接在 `knowledge/` 写时治理平铺/超 25 KB/跨目录矛盾且不手改 `index.md`、先核 Bug 再裁决 `(disproved)`、拒收未结项节点并修订被 `fix bug` 推翻的祖先数据、将挂载 `runtime/knowledge/` 视为假说且一手核读外部源码并跳过未核验 `retired` 工作区，以及私有留出/公开路径脱敏与磁盘优先协同 |
| [watchdog_zh.md](watchdog_zh.md) | `Watchdog` | 7 类场景：开卷先立预期与双向反拥挤/`#0` 重复造轮子/补丁潮/`#0` 前重脚手架、主干累积代码腐化与审查放水、30 分钟默认巡检节奏与极低干预克制/`urgent=true` 缓存纪律和 4/5 次压缩换班、跨 20+ 轮 `dev`-vs-私有留出渐进过拟合与间接泄露、轨迹中段静默回退与不作废 `#0`、核验磁盘真实落地与 `restore_node_ids`/跨根语义撞车，以及双层 `rsi-default` 三方归因、GPU/NUMA 僵尸显存、长 `WORK` 区分保护与止损和实验员/知识卡巡检 |
| [oversight_zh.md](oversight_zh.md) | `Coordinator`、`Supervisor` | 5 类场景：任务层任务书卫生与跨族配置/4 次压缩 55%（5 次强切）换班、常驻 `arbitrate_escalation` 边界与停机后结项汇报、外层 `rsi-default` 接单边界、`Supervisor` 查 `checkpoint.json`/层间隔离与防单任务过拟合/删禁令墙，以及切换时间戳归因防噪声震荡 |
