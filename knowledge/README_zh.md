<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# 知识包目录

[English](README.md) | 简体中文

ForeRSI 在顶层 `knowledge/` 与 Git 忽略的 `local/knowledge/` 下存放可复用的领域知识包。传入 `--knowledge` 会将挂载的知识包或 `<pkg>/<category>` 子专题切片快照至 `<session>/runtime/knowledge/`，单场任务运行期间则由 `sidecar-knowledge-live` 将场内发现写入 `<output-dir>/<session>/knowledge/`。

每张卡片坚持单卡单事、脱离本场会话也能独立看懂。各角色把挂载卡片视为带前提的可证伪假设，结合一手代码与实测验证边界，并在发现反证时通知 `knowledge-1` 审慎界定前提、原地修订或淘汰过时卡片。

## 公共与私有知识包查找优先级

解析 `--knowledge`、工作流默认配置或 `Coordinator` 动态增挂请求时，ForeRSI 按以下五级顺序查找：

1. 显式传入的文件系统目录路径（例如 `./my-kb` 或 `/abs/path/to/my-kb`）
2. 项目或仓库下的私有目录 `local/knowledge/<pkg>/`（由 Git 忽略；含 `index.md` 时同名覆盖公开包，不含 `index.md` 时作为同名公开包的私有配套叠加层）
3. 项目或仓库下的公共目录 `knowledge/<pkg>/`
4. 用户全局私有目录 `~/.config/forersi/knowledge/<pkg>/`（Windows 为 `%APPDATA%\forersi\knowledge`）
5. ForeRSI 随包发行的内置目录 `knowledge/<pkg>/`（安装至 `share/forersi/knowledge/`）

运行提纯或外部调研知识边车产出持久知识包时，`Coordinator` 通过 `submit_task(output_dir=...)` 显式写入上述任一可写路径或当前会话 `knowledge/` 目录。

## 双形态纯 Markdown 目录结构

每个知识包与会话知识目录都采用零 YAML Frontmatter、零操作系统软链接的纯 Markdown 目录树（操作系统软链接在跨机 `--ssh` 镜像与工作区清理后会断成死链）。知识树支持任意深度的专题嵌套，在每个专题目录下维护精简的 `index.md`，并原生并行支持两种卡片形态：

- 纯文字单文件卡：`<topic>/<slug>.md`（单文件，不套多余空目录；普通源码与文献链接直接写在卡片自身的 `## 参考资料`）。
- 文件夹打包卡：`<topic>/<slug>/<slug>.md` 加同目录内真正附带的可复用代码、脚本、模板、配置、图表或子目录示例（如 `.py`、`.cu`、`.sh`、`.j2`、`.yaml`、`examples/...`）。目录内只要有与目录同名的 `<slug>.md` 即判定为卡片目录，不生成 `index.md`，与子主题目录零歧义。
- 旧形态兼容：既有平行结构 `<topic>/<slug>.md` + `<topic>/<slug>/` 以及 `local/knowledge/<pkg>/<topic>/<slug>/` 私有叠加目录继续完全兼容。

```text
knowledge/inference/
├── index.md
└── kernel-design/
    ├── index.md
    ├── kv-cache-alignment.md              # 纯文字单文件卡
    └── wgmma-register-bounds/             # 文件夹打包卡
        ├── wgmma-register-bounds.md
        ├── tile_layout.py
        └── examples/
            └── bench_hopper.sh

local/knowledge/inference/
└── kernel-design/
    └── wgmma-register-bounds/
        └── cluster_bench.sh
```

每张卡片第一行写 `# 命题式标题`，标题下方写一两句 `TL;DR` 摘要（`rebuild_knowledge_index()` 自动兼容带 `TL;DR：` 前缀或普通首段，提取生成各级目录 `index.md`）。

`TL;DR` 下方建议按以下顺序组织章节（同卡统一使用英文或简体中文；无硬代码章节数校验，有真实内容才写、没内容直接跳过，不硬凑）：

| 顺序 | 英文标题 | 中文标题 | 内容建议 |
| --- | --- | --- | --- |
| 1 | `## Background and Motivation` | `## 背景与动机` | 必留：问题背景、关键约束；涉优化任务时写清指标单位与优化方向 |
| 2 | `## Principles and Analysis` | `## 原理与分析` | 可跳过：整体心智模型、参数化不变量、公式推导或瓶颈分析 |
| 3 | `## Method and Implementation` | `## 方法与实现` | 可跳过：模块边界、接口约定与核心实现；仅当附带真实可复用代码、脚本、模板、配置、图表或子目录示例时放进 `<slug>/<slug>.md` 同目录 |
| 4 | `## Experimental Setup` | `## 实验环境与任务设定` | 可跳过：任务目标、数据集或负载、问题规模、软硬件版本与对比基线 |
| 5 | `## Results` | `## 效果` | 可跳过：客观定量对比与额外代价（不使用“最优/到顶/已达极限”等封顶词，不硬塞“剩余优化空间”八股） |
| 6 | `## Applicability and Boundaries` | `## 适用场景与边界` | 可跳过：成立前提、迁移需重标定的参数、收益衰减或失效前提及何时值得重测 |
| 7 | `## Pitfalls and Troubleshooting` | `## 常见坑与排查` | 可跳过：隐蔽工程坑、诊断信号与已验证修复办法 |
| 8 | `## Related Work` | `## 相关工作与知识关联` | 可跳过：相近路线对比及包内相对链接 |
| 9 | `## References` | `## 参考资料` | 可跳过：带连字符的 `- [1] ...` 编号列表，配合正文 `[1]` 标引 |

文件夹打包卡 `<topic>/<slug>/<slug>.md` 引用同目录附属文件用 `./<file>`，引用同包兄弟卡片用 `../<other>.md` 或 `../../<other-topic>/<other>.md`。附属文件单文件上限 2 MiB，单卡总计上限 16 MiB。

在 `Work progress` 的知识标签页中，点开单文件卡或 `<slug>/<slug>.md` 文件夹卡都会先展开主文档正文，同目录与本地叠加附属文件默认全部折叠为附带来源标签、行数与字节数的单行可点击标题。

### 五种公私组合、本地叠加层与场内知识场景

同一套目录布局覆盖全部五种公私与本地代码组合，既不重复分叉公开卡片，也不外泄私有路径：

| 组合场景 | 主文档与附属文件位置 | 坐标记录与校验规则 |
| --- | --- | --- |
| 文档公开 + 配套公开 | `knowledge/<pkg>/<topic>/<slug>/<slug>.md`（或 `<slug>.md`） | 在 `## 参考资料` 记录固定 commit 公开链接、仓内相对路径与核心符号；公开脚本带 Apache-2.0 头；校验器拦截本机或私有路径 |
| 文档私有 + 配套私有 | `local/knowledge/<pkg>/<topic>/<slug>/<slug>.md`（或 `<slug>.md`） | 受 `.gitignore` 保护；`## 参考资料` 可直接记录私有仓库相对路径、版本摘要与符号，无需公开网址 |
| 文档私有 + 配套公开 | `local/knowledge/<pkg>/<topic>/<slug>.md` | 私有文档在 `## 参考资料` 引用公开上游 `https://...` 链接或 `knowledge/<public_pkg>/...` 坐标，免去重复拷贝 |
| 文档公开 + 配套本地私有叠加 | 公开卡 + `local/knowledge/<pkg>/<topic>/<slug>/` | 无需建 `index.md` 或分叉公开卡片，直接在本地叠加目录放置私有脚本、配置或示例；自动合并快照至 `runtime/knowledge/` 并保持公开 Git 仓干净 |
| 场内实时知识与提纯 | `<session>/knowledge/<topic>/<slug>.md` 或 `<slug>/<slug>.md` | `sidecar-knowledge-live` 只标客观状态（本场已实测验证 / 外部未实测线索）；`sidecar-knowledge-distill` 将知识精编为干净自洽的卡片 |

### 校验与原子发布

`validate_knowledge_tree` 与 `validate_companion_overlay_tree` 校验路径安全，拒绝软链接、同名布局冲突与未收录文件，核对包内相对链接，并确认每个配套或本地叠加目录都对应已收录卡片。

在 `live`、`distill` 与 `survey` 回合中，`knowledge-1` 直接在目标 `knowledge/` 目录编辑卡片并调用 `submit_knowledge_turn` 清理字节码残留、校验软链接/相对链接与 25 KB 单卡上限，并原子重建受影响的各级递归 `index.md`。各角色按需借助递归 `index.md`、`rg` 与直接读文件查阅知识，由 `Watchdog` 异步抽检已发布卡片的一手证据忠实度与卡片自身质量。

## 挂载知识包与子专题切片

命令行可重复传入 `--knowledge` 挂载完整知识包或 `<pkg>/<category>` 子专题切片：

```bash
forersi --session sglang-opt \
  --workflow task-inference \
  --task tasks/inference/sglang-throughput_zh.md \
  --knowledge inference/kernel-design \
  --knowledge ./project-kb
```

自定义工作流可在 `BaseWorkflow` 子类上声明默认挂载包与检索目录，Coordinator 也可在运行中动态增挂知识包或按探索席位分派子专题切片：

```python
class CustomServingWorkflow(TaskDefaultWorkflow):
    workflow_name = "task-custom-serving"
    knowledge = ("general", "inference/kernel-design")
    knowledge_dirs = (PACKAGE_DIR / "knowledge", *TaskDefaultWorkflow.knowledge_dirs)
```

活跃会话会将已挂载的知识包快照至 `<session>/runtime/knowledge/` 并写入 `manifest.json`。角色席位的 `AgentAllocation.knowledge` 留空时，默认可见会话挂载的全部知识索引加本场 `<session>/knowledge/`；显式指定包名或 `<pkg>/<category>` 切片时，该席位在首轮简报与步骤提示词中只聚焦分配给它的切片索引与 `<session>/knowledge/`（独立盲审 `Checker` 不挂载知识包）。

## 随包内置领域知识包

ForeRSI 在 `knowledge/` 下按领域主题内置四套纯 Markdown 知识包：

| 知识包名 | 默认挂载工作流 | 核心内容 |
| --- | --- | --- |
| `general` | `task-default`、`task-inference`（`sidecar-knowledge-*` 默认挂载 `general/research-and-learning`） | 科研与学习元知识、Roofline/Amdahl 瓶颈分解、序贯快筛、单一所有者深模块、结构化并发与事务持久化、零泄漏交叉验证、恰当评分规则及清晰技术写作 |
| `inference` | `task-inference` | 吸收式 MLA 与量化 KV 布局、CUDA Graph 分桶、分块预填充与宿主重叠、布局感知算子融合、MoE 分组 GEMM 与负载均衡、块量化、分层 KV 预取、投机解码、缓存感知路由、分离式预填充解码与 KL 校验 |
| `quantum` | 按需挂载（`--knowledge quantum`） | ZX 相位传送与 Clifford 图态提取、Cartan KAK 与量子香农综合、SABRE 路由与对易 DAG 消门、等价图与 TODD `T` 门消减、临时逻辑与门加法器、催化相位梯度、SelectSwap QROAM 与塔域 `GF(2^m)` 乘法 |
| `workflows` | `rsi-default` | 工作流目录契约与步边界内层切换回滚、探索谱系与独立盲审及看门狗治理、磁盘优先 Stigmergy 协同与知识整理及上下文换班 |
