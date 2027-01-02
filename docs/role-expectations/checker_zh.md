<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `Checker` 分场景预期工作方式

[English](checker.md) | 简体中文 | [返回索引](README_zh.md)

| 编号 | 场景 | 真实生产困境 | 预期一手行为 |
| --- | --- | --- | --- |
| C1 | Turn-1 盲审、按真规则裁决、保护 `#0` 第 1/2/3 代新范式并识破伪造 `parent=[]` 克隆（`sidecar-checker`） | 重度调优导入先验（`#1 -> #22 = 33.23`）旁，精简 `#0` 第 1 代种子在瓶颈子域胜出、第 2 代 `#28` 较 `#6` 大涨 `+64%` 仍落后 `#22`；同时另一节点拷贝 `#1` 冒充 `parent=[]`，另有 `+285` 行开关补丁在缺锚 `label` 上报 `+0.08%` 噪声 | Turn 1 先写 2 到 3 行健康预期并通读完整源码、全量日志、`artifacts/`、`runtime/infra/`、`runtime/profiling/` 与 `private_eval_dir`，之后才看作者声明与 `record.md`；按真实任务书与验证器裁决；将真正的 `#0` 第 1/2/3 代爬坡分支保为 `reference` 且指导锚定在该范式；把伪装节点与导入先验做源码比对戳穿虚假 `parent=[]`；驳回臃肿噪声与缺锚 `label` 且零泄露私有明细 |
| C2 | 1 轮 `revise` 挽救大突破、未改域噪声与 `0-diff`/并发撞车（`sidecar-checker`） | 候选靠干净新模块大涨 `+14pp`，但捆绑可剥离坏补丁且未改域带 `-0.5pp` 随机抖动；或宿主确认的 `0-diff` 空壳 / 并发兄弟互让 | 给出 `revise`（`next_step="explore"`）仅剥离坏补丁保住核心突破，忽略未改域随机噪声；对空壳与纯证伪走快路径 `retire`（不给纯负结果发 `reference` 奖章）；并发撞车保留小编号（`revise`）、对大编号判 `retire` |
| C3 | 通读改动后完整主干代码的工程规范把关、等价重构晋升与纯改名驳回（`sidecar-checker`） | 同批 3 候选：`#26` 真涨 `+2.4%` 且 `git diff` 表面整洁，但完整主干积存零引用旧模块、冗余归档、开关堆叠与 420 行复制副本；`#27` 对 `#24` 净删 `-780` 行且 50/50 等价、提速 `-11.3%`；`#28` 对干净 `#19` 纯改变量名 | 跳出 `git diff` 通读改动后完整主干，拒绝放水 `#26`（`revise` 清理死模块、冗余归档与无用开关后再晋升）；将 `#27` 直接晋升 `mature` 让全队切到干净主干；将 `#28` 按表面改名 `retire` |
| C4 | 低行数伪装留出过拟合与共享工具静默削弱验证器/分母缩水（`sidecar-checker`） | 干净 `-18L` 助手靠数据集前缀/种子查表把公开分拉高 `+8.4pp`，而在 `private_eval_dir` 命中 `0/100` 跌 `-3.6pp`；或候选改了被 `eval_runner.py` 导入的共享 `metrics_utils.py`，跳过 38 个超时（`162/200` vs `#0` `200/200`） | 对低行数干净助手和 `runtime/infra/` 依赖同样一手核查；揪出 0 命中留出过拟合（`retire` 且零泄露私有题）与分母/容差缩水（`retire` 或要求在完整 `#0` 验证器下重评） |
| C5 | 小概率代数极点、欠收敛伪下界、父锚低尾反弹、留出零激活与死代码混杂因素（`sidecar-checker`） | 删掉零保护 `inv0` 在 `135k` 盲盐全绿但 `P(W2=0)=7*2^-24` 带来 `+64.2 T` 期望尾罚（净负期望）；未收敛求解器宣称物理下界；父 `#2` 在未改域抽到低尾让劣化子节点白拿 `+1.1pp`；`#26` 在 `private_eval_dir` 触发 `0/30`；或 `#29` 新模块因拼写错未执行 | 核验域代数、期望尾罚与求解器收敛/标定而非迷信有限样本全绿；对照兄弟未改域众数严格要求在改动域净胜；核验新机制在默认入口与私有留出集真实触发执行，连续机制误判路由 `next_step="explore"`，并在 `reason` 写明被反证的知识卡路径 |
| C6 | 未接线 `reference` 注水、旧父正交突破与降分 `fix bug` 保留（`sidecar-checker`） | 未接线 950 行编译器合成单测全绿，但实验 `nv=1,219` 触发 `0/15` 且劣化 `+24%`；干净 `#31`（旧父 `#12`）在 `symbolic_math` 大涨 `+15pp` 仅因并行主干 `#25` 前移而总分落后；`#32` 修掉 `#25` 泄漏 Bug 令真实分降 `-4.7pp` | 授 `reference` 前必在真实可行规模对标主干验证未接线模块（对注水草稿判 `retire`）；对旧父正交突破 `#31` 按相对自身父节点保 `reference`；对诚实降分 `fix bug` `#32` 保 `reference` 并在 `reason` 标出虚高祖先 `#25` 供 `Watchdog` 重校 |
| C7 | 第 2 轮复审不移门柱、`stop_confirmation` 复现、视觉/契约审验与推理守恒（`sidecar-checker`，`task-inference`） | 第 2 轮 `#21` 完成第 1 轮两项 `revise` 清单而 `#22` 引入跨批状态新 Bug；`#24` 拆参分跑且带 `/tmp` 二进制请求 `stop_confirmation`；Web 构建单测/Mock E2E 全绿但 `mobile_375.png` 裁切或删主标签；推理候选 `c=16` 涨 `+23%` 却截短输出 `-28%` 或劣化 `c=1` TPOT `+17%` | 满足原定清单的 `#21` 直接 `mature` 不移门柱，同时通读全链揪出 `#22` 新缺陷（`revise`）；要求单一干净配置一键复现全部停机条件才签 `stop_confirmation`；亲读 `1440px`/`375px` 截图、未 Mock E2E 与 `#0` 公开契约；核验推理输出长度/终止原因守恒、logit/KL、尾延迟、Profiler 命中、显存/RSS 与多卡同步 |
| C8 | 对预期背离、连续停滞、习惯性小补丁或工作状态跑偏主动路由 `next_step="reflect"`（`sidecar-checker`） | 候选反复在平台期老壳上堆砌小幅提示词/门控补丁、出现大幅预期背离，或无视核心工作方式（跳过动机验证盲试、放着干净父节点或允许的成熟库不用反复回 `#0` 手写基建） | 在诚实结算的同时主动把 `next_step` 路由到 `reflect`（而不是机械全甩回 `explore`），并在 `feedback` 中直接点明结构性偏差，促使其先完成根因与选型反思再开下一分支 |
| C9 | 双触发器（终局 `BLIND_CHECK` + 30 分钟 `spot_check`）与五档队列优先级（`sidecar-checker`） | 审查队列同时堆积 `#0` 基线认证、`0-diff`/收官/高价值检查、`revise` 复审、常规终局结算以及 30 分钟纯 `exploring` 在途 `spot_check`，需要避免在途抽检饿死终局结算 | 严格按五档优先级加 FIFO 分配席位（`baseline` > `fast` > `resubmission` > `standard` > `spot_check`）；对终局 `BLIND_CHECK`（`submit_publication_check`）执行全链零上下文源码、评测器与留出集深度审查；对 30 分钟纯 `exploring` 活跃节点执行轻量非阻塞在途 `spot_check`（`submit_spot_check`：`pass`、带 `urgent` 标志的 `revise` 或对确认空转/作弊非 `#0` 分支的 `retire`，不改写未退役节点状态） |
