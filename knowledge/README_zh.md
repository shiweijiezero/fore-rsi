<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# 知识包目录

[English](README.md) | 简体中文

ForeRSI 在顶层 `knowledge/` 与 Git 忽略的 `local/knowledge/` 下按领域存放可复用的只读知识包。传入 `--knowledge` 会将指定知识包或 `<pkg>/<category>` 子专题切片快照至 `<session>/runtime/knowledge/`。单场任务运行期间，`sidecar-knowledge-live` 将经实验确认的实证发现以及针对未闭合主瓶颈主动拓荒的一手先验写入 `<output-dir>/<session>/knowledge/`（尚未经本场全量评测的主动拓荒卡片会在第 5 节与第 6 节显式标注），把跨场输入与单场产出清晰隔开；需要跨会话长期复用时，再通过 `sidecar-knowledge-distill` 去除单场偶然参数并合入目标持久知识包。

每篇知识卡片都将第 5 节的受限实验出处（如实记录测出数据的具体硬件型号、软件版本与负载分布）同标题及第 3、4 节的参数化核心机理、第 2 与第 6 节的三层适用边界（跨平台与跨框架通用不变量层、换平台或换规模时需重标定的参数层、特定厂商驱动或版本专属约束层）清晰分开。一线角色将一切知识条目当作绑定前提的可证伪先验假设：即使第 5 节数据测自其他厂商硬件，只要第一层通用不变量命中当前主瓶颈，就会代入本机参数在当前源码上跑 15 秒内本地探针验证；遇到前人记录的负面死路时，只要当初导致失败的物理前提已经改变，就会重新用秒级探针检验突破，并在实验推翻旧结论时记录一手反证，交由 `Knowledge`（`knowledge-1`）原地修订或删除过时卡片。

## 公共与私有知识包查找优先级

解析 `--knowledge`、工作流默认配置或 `Coordinator` 动态增挂请求时，ForeRSI 按以下五级顺序查找：

1. 显式传入的文件系统目录路径（例如 `./my-kb` 或 `/abs/path/to/my-kb`）
2. 项目或仓库下的私有目录 `local/knowledge/<pkg>/`（由 Git 忽略，同名优先覆盖公共与内置知识包）
3. 项目或仓库下的公共目录 `knowledge/<pkg>/`
4. 用户全局私有目录 `~/.config/forersi/knowledge/<pkg>/`（Windows 为 `%APPDATA%\forersi\knowledge`）
5. ForeRSI 随包发行的内置目录 `knowledge/<pkg>/`（安装至 `share/forersi/knowledge/`）

运行 `sidecar-knowledge-distill` 或 `sidecar-knowledge-survey` 产出持久知识包时，`Coordinator` 通过 `submit_task(output_dir=...)` 显式写入目标路径（支持显式路径、`local/knowledge/<pkg>/`、`knowledge/<pkg>/`、`~/.config/forersi/knowledge/<pkg>/` 或 `<session>/knowledge/`）。

## 扁平九小节 Markdown 结构

每个知识包与会话 `<session>/knowledge/` 统一采用零 YAML Frontmatter 的扁平单层目录：根目录放置 `<root>/index.md`，下一级按专题分类存放 `<category>/<slug>.md` 文章，并支持可选的同名 `<category>/<slug>/` 配套代码目录（允许包含多级子目录）存放完整可运行模块、算子内核、测试向量与 `< 15 s` 探针脚本：

```text
local/knowledge/
└── inference/
    ├── index.md
    ├── kernels/
    │   ├── wgmma-register-bounds.md
    │   └── wgmma-register-bounds/
    │       ├── verify_probe.py
    │       └── kernels/
    │           └── epilogue_wgmma.cu
    └── scheduling/
        └── chunked-prefill-tail-bounds.md
```

每篇文章第一行写 `# 命题式标题`，标题下方（第一个 `##` 之前）用一两句平实自然的话写出核心导读摘要，`rebuild_knowledge_index` 会在 1 ms 内提取该导读自动生成 `<root>/index.md`。导读下方按固定顺序包含同一种语言（英文或简体中文）的九个二级小节：

| 顺序 | 英文标题 | 中文标题 | 内容要求 |
| --- | --- | --- | --- |
| 1 | `## Motivation` | `## 动机` | 具体瓶颈或失效现象，以及常规默认做法为何不够 |
| 2 | `## Applicability` | `## 适用场景` | 三层适用定界：跨厂商硬件与跨框架通用不变量层、迁移异构硬件或规模时需用 `< 15 s` 探针重标定的参数层、特定驱动或版本专属约束层 |
| 3 | `## Principles and Analysis` | `## 原理与分析` | 先用平实语言建立心智模型，再给出剥离单机硬编码的参数化不变量、公式或复杂度边界 |
| 4 | `## Method and Implementation` | `## 方法与实现` | 将单机常数抽为显式参数的机制实现（60 至 80 行内连探针直接内嵌；多模块实现、算子内核与测试集放入 `./<slug>/` 并链接完整源码与 `< 15 s` 探针） |
| 5 | `## Experimental Setup` | `## 实验环境与任务设定` | 受限如实记录测出该组数据的具体出处（任务目标、负载分布、规模、具体软硬件型号版本与强基线，不编造未测平台数据，不写节点流水账） |
| 6 | `## Results and Boundaries` | `## 效果与边界` | 相对强基线的真实净收益、跨硬件或跨规模迁移的参数重标定关系，以及退化或失效的明确边界 |
| 7 | `## Pitfalls and Troubleshooting` | `## 常见坑与排查` | 静默出错模式、可观测诊断信号与修复办法 |
| 8 | `## Related Work` | `## 相关工作与知识关联` | 与外部相近路线的取舍对比，并用 `../<category>/<slug>.md` 相对链接织成包内知识网 |
| 9 | `## References` | `## 参考资料` | 带连字符的 `- [1] ...` 编号列表，写全出处并附可点击 `https://...` 链接（如 `[arXiv:XXXX.XXXXX](https://arxiv.org/abs/...)`、`[org/repo@commit (path)](https://github.com/...)` 或官方文档链接），并在正文引用具体公式、基线数字或源码机制处自然标引 `[1]` |

第 4 节按代码规模分流组织，既不把几百行多文件代码硬塞进单个 `.md` 围栏块，也不为压缩篇幅把真实代码删成残缺伪代码：

- 短小精悍的单片段机制（核心代码连探针在 60 至 80 行以内即可独立跑通）：直接内嵌在 `<category>/<slug>.md` 第 4 节。
- 完整复杂实现、多模块源码、算子或内核（Python、CUDA、Triton、Rust、C++、Bash）、可复用诊断脚本或测试向量集（单文件不超过 2 MiB 以保证 `--ssh` 远端镜像完整同步，公开知识包源码文件开头附 Apache-2.0 SPDX 许可证头）：统一放入同名配套目录 `<category>/<slug>/`（支持 `kernels/...` 等多级子目录）。此时 `<category>/<slug>.md` 第 4 节重点讲透架构边界、核心公开接口骨架与硬不变量，并用标准相对链接 `./<slug>/<file>` 指向配套目录中的完整源码与 `< 15 s` 验证脚本，方便探索席位直接 `import`、拷贝或一行命令执行 `python3 <knowledge_dir>/<category>/<slug>/verify_probe.py`，无需从 Markdown 手工抠代码。

`validate_knowledge_tree` 会在 3 ms 内校验整棵目录树：九个二级小节均非空、正文不含双星号粗体墙与行内反引号胶囊串、全树所有 `../<category>/<slug>.md` 与 `./<slug>/...` 相对链接目标文件均真实存在，且不存在缺少主文章的孤儿伴随目录。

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

ForeRSI 在 `knowledge/` 下按领域主题内置四套知识包：

| 知识包名 | 默认挂载工作流 | 核心内容 |
| --- | --- | --- |
| `general` | `task-default`、`task-inference`（`sidecar-knowledge-*` 默认挂载 `general/research-and-learning`） | 三支柱元知识（守恒定律领域深学与跨学科拓荒、原子机制提纯与写时信念修订、可证伪先验与 `< 15 s` 严苛探针）、单一所有者深模块、结构化并发与事务持久化、零泄漏交叉验证及清晰技术写作 |
| `inference` | `task-inference` | 进程内绑定半径热替换、静态图分桶与池生命周期、吸收式 MLA 与分块线性注意力、MoE 与块量化、分层 KV 预取、投机解码及分离式预填充解码 |
| `quantum` | 按需挂载（`--knowledge quantum`） | ZX 演算相位传送与 Clifford 奇偶提取、Cartan KAK 与量子香农酉矩阵综合、SABRE 双向路由与对易 DAG 化简、等价图饱和与相位多项式 `T` 门消减 |
| `workflows` | `rsi-default`、`forersi-maintain` | 自包含候选工作流目录契约、`WorkflowOverlay` 钩子委托与 `< 1 ms` 故障回滚、在线热切换与停机恢复及干净重开决策边界 |
