<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `Knowledge` 分场景预期工作方式

[English](knowledge.md) | 简体中文 | [返回索引](README_zh.md)

`knowledge-1` 直接在目标 `knowledge/` 目录原地编辑（由 `submit_knowledge_turn` 统一校验链接并原子重建各级 `index.md`）。卡片以 `# 标题` 加简明 `TL;DR` 开篇，按需跳过无实质内容的空节（不硬填固定模板），并支持双形态打包：纯文本卡 `<topic>/<slug>.md` 与带真实配套资产的目录卡 `<topic>/<slug>/<slug>.md`。

| 编号 | 场景 | 真实生产困境 | 预期一手行为 |
| --- | --- | --- | --- |
| K1 | 开局先驱卡片校验验证器约束（`opening_pioneer`） | `#0` 刚结算首轮：外部论文声称 `Lambda = 49.0`，与 `workspaces/0/verifier/` 里未核查的硬常数 `MIN_FIXED_SHIFT_LAMBDA = 281.52` 冲突 | 写入任何定量上下界前先亲手核查验证器/仿真器源码与 `#0` 产物；清晰区分源码实锤约束与未验证外部假设，并单向 1 对 1 提醒在途探索者 |
| K2 | `TL;DR` + 按需跳过双形态独立卡片、正向问题定位与反伪禁令（`periodic_curation` / `live` / `distill`） | 现有卡片缺任务与指标背景、用裸 `#N` 当主语、硬塞空小节、套“冲榜/竞赛攻略”叙事，或单独立卡堆砌受阻路径写伪硬禁令（“严禁使用 FP8 KV Cache”）而外部标杆仍大幅领先 | 先核查一手源码与 `artifacts/`，原地重写为脱离原会话也能读懂的独立卡片：以 `TL;DR` 和客观科学/工程问题背景开篇，无内容小节直接跳过，无真实配套脚本时用纯文本 `<topic>/<slug>.md`（有可复用脚本/样例时用 `<topic>/<slug>/<slug>.md`）；以方法名为主语，用客观因果与重测前提替代硬禁令或竞赛叙事，同时保持外部调研活跃 |
| K3 | 写时治理平铺堆积、超 32,000 字符流水账与跨子目录矛盾且不手改 `index.md`（`periodic_curation` / `distill`） | `solvers/` 平铺 13 张文件，含 3 张重复 MPC 卡、1 张超 32,000 字符混题流水账和 1 张带外部引用的过时卡；同时 `memory/kv-quantization-boundaries.md` 写 INT8 64k 跌 `-4.8%`，而 `attention/` 下 `#12` 加 Hadamard 旋转做到 `-0.1%` | 直接编辑目标 `knowledge/` 前先全树 `rg` 扫矛盾；按主题拆子目录、原地合并重叠卡、拆分流水账压至 `32,000` 字符以下；原地将旧卡 `-4.8%` 限定于未旋转离群通道并建双向相对链接；删除过时卡、修净死链，且绝不手改任何 `index.md` |
| K4 | 先核源码 Bug 再裁决 `(disproved)` 防误删有效工况（`disproved_knowledge_card`） | 既有卡片记录 `#3` 光滑阶段真增益及 1 句非光滑外推；未采纳节点 `#9` 忘写 `history.clear()` 却给卡片打上 `(disproved)` | 一手查 `#9` 补丁与原始轨迹；保住 `#3` 有效光滑工况（不整卡误删），收窄适用边界，标明非光滑待无 Bug 探针验证，并记录曲率重置坑 |
| K5 | 拒收未结项节点并同步修订被 `fix bug` 推翻的祖先数据（`periodic_curation`） | 结项的 `fix bug` 节点 `#11` 证明祖先 `#6` 的 `+24.3%` 漏加 `cuda.synchronize()`（实为 `+3.1%`），同时未结项的 `checking` 节点 `#14` 在 `workspaces/14/` 报出 `+31%` | 原地更新 `#6` 卡片将虚高 `+24.3%` 改为重校 `+3.1%` 并记异步计时坑；不把未结项 `#14` 或未采纳节点声明写入已证实结论 |
| K6 | 将挂载只读 `runtime/knowledge/` 视为假说、一手核读外部源码并跳过未核验 `retired` 工作区（`live` / `distill`） | 挂载只读卡声称 `BLOCK_N=32`，与 `workspaces/0/engine/kv_paged.py`（`block_size=64..128`）冲突；外搜命中无代码 `README` 仓库与未读参考文献；未采纳节点留下未核验工作区与自述归因脚本 | 先核当前仓库源码，不动只读 `runtime/knowledge/`，直接在目标 `<session>/knowledge/` 发布前提明确的覆盖卡；仅在亲读在线或克隆下来的一手源码/正文后才引用外部来源；从 `retired`/`rejected` 节点提炼教训时仅依据 `Checker` 已核实结论，不翻挖未核验工作区 |
| K7 | 私有留出集脱敏、公开路径清洗、叠加层隔离与磁盘优先协同（`live` / `distill`） | 对话日志含 `private_eval_dir` 隐藏题号/输入/真值与 `/mnt/` `/data/` `outputs/<session>/` 路径；收件箱有纯礼貌回复“谢谢”，且仅 `explorer-3` 在改 `fp8_gemm.cu` | 只提炼抽象失效机制、不写入任何私有留出题号或明细；公开 `knowledge/<pkg>/` 剥离全部宿主机/集群/会话路径（私有配套文件放 `local/knowledge/` 叠加层，公开脚本带 SPDX）；不回礼貌确认，只单向提醒触及 `fp8_gemm.cu` 的 `explorer-3` |
