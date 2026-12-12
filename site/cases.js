/*
 * SPDX-License-Identifier: Apache-2.0
 * SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
 *
 * Calm, proportional bilingual copy and example workspace sessions for the ForeRSI homepage.
 */

window.FORERSI_SITE_COPY = {
  en: {
    navWhy: "Results",
    navHow: "How it works",
    navRoles: "Roles & workflows",
    navQuickstart: "Quickstart",
    navDocs: "Documentation",
    heroPillTag: "Zero-GPU Quickstart",
    heroPillText: "Run a complete multi-agent exploration loop on your laptop CPU in 10 min\u00a0→",
    heroTitleHtml: '<span class="brand-accent">Recursive self-improvement</span> for coding agent teams',
    heroDesc:
      "Where a single coding agent stalls in linear trial-and-error, ForeRSI coordinates local claude, codex, pi, and agy agents into specialized teams that explore hypotheses in parallel, run real benchmarks, merge proven wins, and evolve the workflow itself.",
    imSource: "source",
    copy: "Copy",
    copied: "Copied",
    btnStart: "Get started",
    btnGuide: "User Guide",
    vidTab: "▶ Walkthrough",
    vidHint: "28s live loop · click any tab to explore",
    wbHint: "Click any node or tab to inspect",
    vCh1: "1. Terminal launch",
    vCh2: "2. Parallel exploration",
    vCh3: "3. Trunk synthesis",
    vCh4: "4. Team & knowledge",
    vPause: "Pause",
    vPlay: "Play",
    tuiWp: "Work progress",
    tuiTerm: "Terminal",
    tuiPause: "⏸ Pause",
    tuiStop: "■ Terminate",
    tabDag: "Exploration graph",
    tabTeam: "Agent team",
    tabOverview: "Overview",
    tabKnowledge: "Task knowledge",
    tabCost: "Cost & usage",
    wd1: "◈ Watchdog #1 · Progress review",
    wd2: "◈ Watchdog #2 · Synthesis note",
    f1Val: "pi · codex · claude · agy",
    f1Desc: "Runs directly over local coding CLIs & existing subscriptions",
    f2Val: "Task · Workflow · Core",
    f2Desc: "Solutions, Python workflows, and runtime evolve on one engine",
    f3Val: "forersi-terminal",
    f3Desc: "Built-in Rust multiplexer with live exploration DAG & cost view",
    f4Val: "Linux · macOS · Windows",
    f4Desc: "Apache-2.0 open source with background detach, stop & resume",
    whyTitle: "From single-agent trial-and-error to compounding team breakthroughs",
    whyDesc:
      "Instead of hoping one long chat session stumbles onto an optimal solution, ForeRSI separates exploration, real hardware measurement, independent verification, and cross-branch synthesis.",
    cmpBadTag: "Single coding agent",
    cmpBadTitle: "Linear single-branch guessing",
    cmpBad1: "Tries ideas one by one; loses earlier context and repeats dead ends across long sessions.",
    cmpBad2: "Edits code and runs its own ad-hoc checks in one loop, risking diluted tests or truncated runs.",
    cmpBad3: "Know-how disappears when the chat ends; the next task starts from scratch.",
    cmpGoodTag: "ForeRSI Agent Team",
    cmpGoodTitle: "Parallel exploration & verified synthesis",
    cmpGood1: "Multiple Explorers test orthogonal hypotheses in isolated Git worktrees and merge complementary wins.",
    cmpGood2: "Dedicated Experimenters run canonical benchmarks on warm hardware while Checker & Watchdog verify parity.",
    cmpGood3: "Accumulates domain knowledge_base/ entries and evolves reusable Python workflows via --workflow rsi-default.",
    tr1Tag: "GPU Inference · SGLang Qwen3.5-35B-A3B",
    tr1Title: "c16 P95 streaming interactivity",
    tr1Delta: "+98.9%",
    tr1Sub: "67.7 → 134.7 tok/s",
    tr1B0: "#0 TP2 BF16 baseline",
    tr1B1: "#1 Two-tier adaptive MTP",
    tr1B2: "#4 Variable-width CUDA supergraph",
    tr1B3: "#5 Synthesized trunk (#1 + #4)",
    tr1Foot: "c16 throughput +9.6% (242.8 tok/s) · GSM8K accuracy parity PASS",
    tr1Link: "View inference task →",
    tr2Tag: "Laptop CPU (10 min) · Kaggle House Prices",
    tr2Title: "Locked holdout log-RMSE (lower is better)",
    tr2Delta: "-21.9%",
    tr2Sub: "0.1462 → 0.1142",
    tr2B0: "#0 Frozen split & Ridge baseline",
    tr2B1: "#2 Pre-split target encoding",
    tr2B1Val: "Rejected by Checker (fold leakage)",
    tr2B2: "#1 + #3 Domain ratios & fold-local GBDT",
    tr2B3: "#4 Out-of-fold linear + GBDT blend",
    tr2Foot: "9m 42s on 4-thread laptop CPU · verified submission.csv ($3.40)",
    tr2Link: "Try 10-min CPU task →",
    ctaTitle: "Ready to run your first multi-agent experiment?",
    ctaDesc:
      "Reuse your existing local Claude Code, Codex, Pi, or Antigravity sign-in with zero proxy setup—start with the 10-minute laptop CPU quickstart or point ForeRSI at your own repository.",
    ctaBtn1: "10-Min CPU Quickstart →",
    ctaBtn2: "Read Documentation",
    ctaBtn3: "Star on GitHub ★",
    howTitle: "Continuous improvement across three layers",
    howDesc:
      "ForeRSI pairs concrete task execution with workflow refinement and core infrastructure evolution on the same runtime, evaluating progress by effectiveness, turnaround efficiency, and compute cost.",
    dL1Head: "Task layer: execute concrete tasks",
    dL1Tag: "Workflow",
    dStep1: "Explore ideas",
    dStep2: "Implement in worktree",
    dStep3: "Run real evaluation",
    dLoopNote: "Measured feedback drives the next round",
    dWdRole: "Watchdog",
    dWdDesc: "Live oversight, nudges & knowledge curation",
    dArrow1Down: "Recurring bottlenecks across runs",
    dArrow1Up: "Save validated workflow for reuse",
    dL2Head: "Workflow layer: evolve workflows",
    dL2Tag: "--workflow rsi-default",
    dL2Step1: "Author candidate workflow",
    dL2Step2: "Validate on real task run",
    dArrow2Down: "General mechanisms sink into core",
    dArrow2Up: "Extend runtime capabilities",
    dL3Head: "Infrastructure layer: evolve core foundations",
    dL3Tag: "Human + Agent",
    dL3Step1: "Extend core runtime modules",
    dL3Step2: "Re-engineering & human review",
    l1Badge: "Layer 1",
    l1Title: "Task layer — execute concrete tasks",
    l1Body:
      "Following a workflow, the team explores testable hypotheses in parallel, implements changes in isolated workspaces, and runs real evaluations. Independent review and Watchdog oversight keep measurements accurate while accumulating proven solutions and domain knowledge.",
    l2Badge: "Layer 2",
    l2Title: "Workflow layer — supervise and refine workflows",
    l2Body:
      "Because a workflow is Python code, role prompts, and accumulated know-how, recurring bottlenecks across runs are addressed with --workflow rsi-default: drafting candidate workflows, validating them on real tasks, and saving proven workflows as reusable directories.",
    l3Badge: "Layer 3",
    l3Title: "Infrastructure layer — evolve core foundations",
    l3Body:
      "When mechanisms discovered during workflow iteration generalize across domains, humans and agents extend ForeRSI's core scheduling, workspace isolation, backend integration, and storage modules after human review.",
    std1Title: "Effectiveness",
    std1Body: "Deliver measurable gains on target metrics and accuracy under consistent evaluation conditions.",
    std2Title: "Efficiency",
    std2Body: "Shorten end-to-end turnaround across hypothesis generation, empirical validation, and branch integration.",
    std3Title: "Cost",
    std3Body: "Keep LLM token usage and experimental compute proportional to verified progress.",
    rolesTitle: "Specialized roles with clear boundaries",
    rolesSub:
      "In the built-in general workflow, five roles divide exploration, verification, measurement, and oversight. At the workflow layer, three roles refine workflows themselves.",
    scopeBoth: "Task & RSI",
    scopeTask: "Task layer",
    scopeRsi: "Workflow RSI",
    rCoord: "Clarifies goals and constraints, manages budgets and team size, and responds to user input.",
    rExp: "Researches the problem and prior evidence, implements candidates in isolated worktrees, and concludes branches from measured data.",
    rChk: "Independently checks proposed ideas, code changes, test plans, and stop conditions against task constraints.",
    rExr: "Manages test resources, runs evaluations, confirms environment cleanup, and reports structured measurements.",
    rWd: "Reviews cross-branch regressions and blind spots, nudges teammates when needed, and curates the session knowledge base.",
    rSup: "Used in --workflow rsi-default to audit task runs, author candidate workflows, and validate them on real sessions.",
    wfTitle: "Built-in workflows & native CLI backends",
    wfSub:
      "Select a built-in workflow or load a custom Python workflow directory, and assign roles across any combination of local coding CLIs.",
    wTagBuiltIn: "Built-in",
    wTagMeta: "Evolution",
    wTagExt: "Extensible",
    wDefault: "General five-role workflow for software engineering, algorithms, and open-ended research tasks.",
    wInf: "Inference optimization tailored to a target model, accelerator, and concurrency workload across kernels, scheduling, and memory.",
    wRsi: "Three-role workflow (Coordinator, Supervisor, Checker) for creating and refining task workflows into reusable directories.",
    wCustom: "Custom or evolved workflow loaded from a local directory, Python file, or module:ClassName target.",
    beTitle: "Native agent CLI backends",
    beSub: "Mix harnesses and models per role within a single session.",
    bePi: "Default multi-provider coding CLI",
    beCodex: "OpenAI local coding agent CLI",
    beClaude: "Anthropic local coding agent CLI",
    beAgy: "Google Antigravity agent CLI",
    beNote:
      "Before opening a new session, ForeRSI installs the selected CLI if missing, checks credentials, and guides native sign-in directly in the terminal.",
    qsTitle: "Start a session in minutes",
    qsDesc:
      "Describe your objective interactively in the entry pane or pass a Markdown task file with --task. Detach at any time and let the team continue running in the background.",
    d1Title: "User Guide",
    d1Desc: "Writing effective task files, steering a live team, and reading reports.",
    d2Title: "CLI Reference",
    d2Desc: "Commands, role model overrides, status tables, and session storage layout.",
    d3Title: "Custom Workflows",
    d3Desc: "Python SDK, custom roles, step schemas, and validation hooks.",
    d4Title: "Example Tasks",
    d4Desc: "10-minute laptop CPU quickstart, SGLang inference, and workflow RSI templates.",
    qCpu: "CPU quickstart",
    qInf: "SGLang inference",
    qRsi: "Workflow RSI",
    qSess: "Manage sessions",
    footTagline:
      "Role-specialized coding agent teams for multi-round exploration, real experiments, and workflow evolution.",
    footLicense: "Released under the Apache-2.0 License.",
    footColArch: "Architecture",
    footColDocs: "Documentation",
    footColProj: "Project",
    footTasks: "Example Tasks",
    footContrib: "Contributing",
    footIssues: "Issues & Discussions",
    urls: {
      docsIndex: "./docs/",
      guide: "./docs/guide/",
      cli: "./docs/cli/",
      wf: "./docs/workflows/",
      tasks: "./docs/tasks/",
      cpuTask: "./docs/tasks/kaggle-house-prices/",
      infTask: "./docs/tasks/sglang-throughput/",
      contrib: "./docs/contributing/",
    },
    snippets: {
      cpu: {
        summary: "Run a complete 10-minute multi-agent loop on a laptop CPU without GPUs:",
        code:
`# Download dataset & launch 10-minute CPU exploration loop
mkdir -p data/house-prices
kaggle competitions download \\
  -c house-prices-advanced-regression-techniques \\
  -p data/house-prices
unzip -o data/house-prices/*.zip -d data/house-prices

forersi --session kaggle-house-prices \\
  --workflow default \\
  --task tasks/kaggle/house-prices-cpu.md`,
      },
      inference: {
        summary: "Launch an SGLang throughput & latency optimization session on GPU hardware:",
        code:
`# Optimize BF16 throughput & P95 interactivity across c1 and c16
forersi --session sglang-throughput \\
  --workflow inference \\
  --harness pi \\
  --model gpt-5.4 \\
  --task tasks/inference/sglang-throughput.md`,
      },
      rsi: {
        summary: "Refine an existing task workflow against real session trajectories:",
        code:
`# Evolve a reusable workflow directory from prior session records
forersi --session rsi-inference \\
  --workflow rsi-default \\
  --reference sglang-throughput \\
  --task tasks/rsi-default/rsi-inference.md`,
      },
      session: {
        summary: "Inspect active sessions, re-open Work progress, or pause and resume later:",
        code:
`# List sessions or re-open the terminal workspace
forersi list
forersi --session sglang-throughput

# Pause while keeping checkpoints, or resume later
forersi stop --session sglang-throughput
forersi resume --session sglang-throughput`,
      },
    },
  },

  zh: {
    navWhy: "实测效果",
    navHow: "工作原理",
    navRoles: "角色与工作流",
    navQuickstart: "快速开始",
    navDocs: "文档",
    heroPillTag: "无 GPU 快速体验",
    heroPillText: "笔记本 CPU 10 分钟跑通完整多 Agent 探索与验证闭环\u00a0→",
    heroTitleHtml: '面向多 Agent 团队的<br class="desk-br" /><span class="brand-accent">递归自我改进</span>框架',
    heroDesc:
      "单个 Coding Agent 往往困于单线试错。ForeRSI 将本地 claude、codex、pi、agy 组织成职责分明的团队——并行分支探索、在真实环境中跑实验、合并实测突破，并持续演进工作流。",
    imSource: "源码安装",
    copy: "复制",
    copied: "已复制",
    btnStart: "快速开始",
    btnGuide: "用户指南",
    vidTab: "▶ 实录演示",
    vidHint: "28 秒完整闭环演示 · 也可点击右侧场景交互体验",
    wbHint: "点击任意节点或标签页查看详情",
    vCh1: "1. 终端启动",
    vCh2: "2. 并行探索",
    vCh3: "3. 分支合流",
    vCh4: "4. 团队与知识库",
    vPause: "暂停",
    vPlay: "播放",
    tuiWp: "工作进展",
    tuiTerm: "终端",
    tuiPause: "⏸ 暂停",
    tuiStop: "■ 终止",
    tabDag: "探索图",
    tabTeam: "Agent 团队",
    tabOverview: "概览",
    tabKnowledge: "任务知识库",
    tabCost: "成本与用量",
    wd1: "◈ 巡查报告 #1 · 阶段进展审视",
    wd2: "◈ 巡查报告 #2 · 分支合流建议",
    f1Val: "pi · codex · claude · agy",
    f1Desc: "直接调用本地主流 Agent CLI，复用本机已有订阅与凭据",
    f2Val: "任务层 · 工作流层 · 底座层",
    f2Desc: "在同一套运行时上协同推进问题求解、工作流改进与底层演进",
    f3Val: "forersi-terminal",
    f3Desc: "内置 Rust 终端工作区，直观呈现探索图谱、团队状态与用量",
    f4Val: "Linux · macOS · Windows",
    f4Desc: "Apache-2.0 开源协议，支持退回后台持续运行与断点恢复",
    whyTitle: "告别单 Agent 单线试错，让实测突破持续复利",
    whyDesc:
      "不再指望一条漫长的单线对话碰运气撞出最优解——ForeRSI 将并行假设探索、真机实验测量、独立口径核查与互补方案合流拆成清晰闭环。",
    cmpBadTag: "单 Agent 线性对话",
    cmpBadTitle: "单分支串行试错，易卡死或失真",
    cmpBad1: "一次只能试一个方向，长会话压缩后容易遗忘几小时前已证伪的死胡同。",
    cmpBad2: "改代码与跑测试混在同一上下文，遇到瓶颈时容易放宽测试条件或截断评测样本。",
    cmpBad3: "经验随聊天结束即流失，下一次跑同类任务又要从零摸索。",
    cmpGoodTag: "ForeRSI 多角色团队",
    cmpGoodTitle: "并行隔离探索 + 真机实测与主干合流",
    cmpGood1: "多名 Explorer 在独立 Git worktree 中并行验证正交假设，把实测互补的突破合流进统一主干。",
    cmpGood2: "专职 Experimenter 复用热环境执行标准评测，独立 Checker 与 Watchdog 全程核验样本与指标口径。",
    cmpGood3: "自动沉淀领域 knowledge_base/，并通过 --workflow rsi-default 将工作流本身演进为可复用目录。",
    tr1Tag: "GPU 推理优化 · SGLang Qwen3.5-35B-A3B",
    tr1Title: "并发 16 P95 流式交互速度（越高越好）",
    tr1Delta: "+98.9%",
    tr1Sub: "67.7 → 134.7 tok/s",
    tr1B0: "#0 TP2 BF16 起始基线",
    tr1B1: "#1 两档自适应投机步长",
    tr1B2: "#4 异构变宽块验 CUDA 超级图",
    tr1B3: "#5 统一主干合流 (#1 + #4)",
    tr1Foot: "并发 16 输出吞吐 +9.6% (242.8 tok/s) · GSM8K 准确度无损通过",
    tr1Link: "查看推理任务模板 →",
    tr2Tag: "本机 CPU 10 分钟入门 · Kaggle 房价预测",
    tr2Title: "独立留出集对数误差 holdout_log_rmse（越低越好）",
    tr2Delta: "-21.9%",
    tr2Sub: "0.1462 → 0.1142",
    tr2B0: "#0 冻结数据集切分与 Ridge 基线",
    tr2B1: "#2 切分前计算全局目标均值编码",
    tr2B1Val: "Checker 审查驳回（跨折数据泄漏）",
    tr2B2: "#1 + #3 领域交互特征与折内 GBDT",
    tr2B3: "#4 折外正则线性模型 + 树模型融合",
    tr2Foot: "本机 4 线程 CPU 耗时 9 分 42 秒 · 产出有效 submission.csv ($3.40)",
    tr2Link: "10 分钟亲自体验 →",
    ctaTitle: "准备好用多 Agent 团队跑第一个实验了吗？",
    ctaDesc:
      "直接复用本机已登录的 Claude Code、Codex、Pi 或 Antigravity 账号，无需额外配置中转网关——先花 10 分钟在本机 CPU 上体验完整闭环，或直接指向你的代码库开跑。",
    ctaBtn1: "10 分钟 CPU 快速上手 →",
    ctaBtn2: "浏览在线文档",
    ctaBtn3: "在 GitHub 点亮 Star ★",
    howTitle: "在三个层次上持续改进",
    howDesc:
      "ForeRSI 在同一套运行时上协同推进具体任务求解、工作流改进与底层模块演进，统一从效果、推进效率与资源成本三个维度衡量进展。",
    dL1Head: "任务层：执行具体任务",
    dL1Tag: "Workflow",
    dStep1: "探索方案",
    dStep2: "隔离工作区实现",
    dStep3: "运行真实实验",
    dLoopNote: "实测反馈驱动下一轮迭代",
    dWdRole: "Watchdog",
    dWdDesc: "实时巡检纠偏与领域知识沉淀",
    dArrow1Down: "多次运行暴露共性短板",
    dArrow1Up: "沉淀可复用 Workflow 目录",
    dL2Head: "工作流层：演进 Workflow",
    dL2Tag: "--workflow rsi-default",
    dL2Step1: "编写候选 Workflow",
    dL2Step2: "同任务真实会话验证",
    dArrow2Down: "通用能力下沉至核心",
    dArrow2Up: "扩展底层运行时能力",
    dL3Head: "基础设施层：演进底层底座",
    dL3Tag: "人类 + Agent",
    dL3Step1: "扩展调度与隔离模块",
    dL3Step2: "再工程化与人工确认",
    l1Badge: "第一层",
    l1Title: "任务层 — 解决具体问题",
    l1Body:
      "团队按工作流分工协作，并行探索可检验方案、在隔离工作区修改代码并运行真实实验。独立审查角色与 Watchdog 全程把关纠偏，持续沉淀有效方案与领域知识。",
    l2Badge: "第二层",
    l2Title: "工作流层 — 监督与改进工作流",
    l2Body:
      "工作流本身也是 Python 代码、角色提示词与经验库。针对运行中暴露的共性短板，可通过 --workflow rsi-default 设计候选工作流并在真实任务上验证，沉淀为可直接复用的工作流目录。",
    l3Badge: "第三层",
    l3Title: "基础设施层 — 演进底层底座",
    l3Body:
      "当工作流迭代验证出跨领域通用的机制时，开发者与 Agent 共同扩展多 Agent 调度、工作区隔离、后端接入与存储模块，经人工确认后合入主干。",
    std1Title: "效果",
    std1Body: "在一致的评测口径下，让目标指标与准确度取得实测提升。",
    std2Title: "效率",
    std2Body: "缩短从提出思路、实验验证到分支整合的端到端周转周期。",
    std3Title: "成本",
    std3Body: "让模型调用与实验算力消耗同实际进展保持合理比例。",
    rolesTitle: "职责清晰的多角色协作",
    rolesSub:
      "内置通用工作流由五类角色协同完成探索、审查、实验与巡检；在工作流层则由三类角色配合演进工作流本身。",
    scopeBoth: "任务层 & 工作流层",
    scopeTask: "任务层",
    scopeRsi: "工作流演进",
    rCoord: "解析任务目标与约束，统筹资源预算与团队规模，响应用户指令。",
    rExp: "分析问题与已有证据，在独立工作区实现候选方案，并根据实测结果总结结论。",
    rChk: "对照任务约束与实测证据，独立审查候选方案、代码改动、测试口径与结束条件。",
    rExr: "管理实验资源，执行评测并确认环境清理干净，提交结构化的实测结果。",
    rWd: "独立排查跨分支性能回退、探索盲区与流程浪费，按需发出提醒并整理会话知识库。",
    rSup: "在 --workflow rsi-default 中查阅任务运行记录，编写候选工作流并在真实会话上验证。",
    wfTitle: "内置工作流与原生 CLI 后端",
    wfSub:
      "可直接选用内置工作流或加载自定义 Python 工作流目录，并在同一会话内按角色搭配不同的本地 Agent CLI。",
    wTagBuiltIn: "内置",
    wTagMeta: "演进",
    wTagExt: "可扩展",
    wDefault: "通用五角色工作流，适用于软件工程、算法设计与开放式课题探索。",
    wInf: "推理优化工作流，围绕目标模型、芯片与并发负载协同优化算子、调度与显存管理。",
    wRsi: "三角色工作流构建与改进工作流（Coordinator、Supervisor、Checker），产出可复用的工作流目录。",
    wCustom: "从本地目录、Python 文件或 module:ClassName 加载自定义或演进后的工作流。",
    beTitle: "支持的本地 Agent CLI（--harness）",
    beSub: "同一会话内支持按角色混搭不同后端与模型。",
    bePi: "默认多模型本地 Coding CLI",
    beCodex: "OpenAI 官方本地 Coding CLI",
    beClaude: "Anthropic 官方本地 Coding CLI",
    beAgy: "Google Antigravity 本地 CLI",
    beNote:
      "启动新会话前，如果本机尚未安装所选后端 CLI，ForeRSI 会自动完成安装、检查凭据并在终端内引导原生登录。",
    qsTitle: "几分钟内启动你的第一个会话",
    qsDesc:
      "可以在入口窗格直接通过对话交代任务，也可以通过 --task 传入 Markdown 任务文件。运行期间随时可退回后台，让团队继续推进。",
    d1Title: "用户指南",
    d1Desc: "编写高质量任务文件、在运行中调控团队及阅读汇总报告。",
    d2Title: "CLI 参考",
    d2Desc: "命令行参数、按角色指定后端与模型、状态表与目录结构。",
    d3Title: "自定义工作流",
    d3Desc: "Python SDK 接口、自定义角色定义、单步模型与校验钩子。",
    d4Title: "示例任务模板",
    d4Desc: "本机 CPU 10 分钟快速上手、SGLang 推理优化与工作流演进模板。",
    qCpu: "本机 CPU 入门",
    qInf: "SGLang 推理优化",
    qRsi: "工作流演进",
    qSess: "会话管理",
    footTagline: "面向多角色 Coding Agent 团队的多轮探索、真实实验与工作流持续改进框架。",
    footLicense: "基于 Apache-2.0 开源协议发布。",
    footColArch: "核心架构",
    footColDocs: "开发文档",
    footColProj: "开源项目",
    footTasks: "示例任务",
    footContrib: "参与贡献",
    footIssues: "问题反馈与讨论",
    urls: {
      docsIndex: "./docs/zh/",
      guide: "./docs/zh/guide/",
      cli: "./docs/zh/cli/",
      wf: "./docs/zh/workflows/",
      tasks: "./docs/zh/tasks/",
      cpuTask: "./docs/zh/tasks/kaggle-house-prices/",
      infTask: "./docs/zh/tasks/sglang-throughput/",
      contrib: "./docs/zh/contributing/",
    },
    snippets: {
      cpu: {
        summary: "无需 GPU，在笔记本 CPU 上用 10 分钟体验完整的多轮探索与交叉验证闭环：",
        code:
`# 下载数据并启动本机 CPU 10 分钟多轮探索闭环
mkdir -p data/house-prices
kaggle competitions download \\
  -c house-prices-advanced-regression-techniques \\
  -p data/house-prices
unzip -o data/house-prices/*.zip -d data/house-prices

forersi --session kaggle-house-prices \\
  --workflow default \\
  --task tasks/kaggle/house-prices-cpu_zh.md`,
      },
      inference: {
        summary: "在 GPU 环境中启动 SGLang 推理吞吐与交互延迟优化任务：",
        code:
`# 协同优化并发 1 与并发 16 下的输出吞吐与 P95 交互速度
forersi --session sglang-throughput \\
  --workflow inference \\
  --harness pi \\
  --model gpt-5.4 \\
  --task tasks/inference/sglang-throughput_zh.md`,
      },
      rsi: {
        summary: "结合已有任务运行记录监督并迭代改进工作流：",
        code:
`# 基于前序运行记录重构并验证可复用的工作流目录
forersi --session rsi-inference \\
  --workflow rsi-default \\
  --reference sglang-throughput \\
  --task tasks/rsi-default/rsi-inference_zh.md`,
      },
      session: {
        summary: "查看会话列表、重新打开工作进展视图，或随时暂停与恢复：",
        code:
`# 查看会话状态或重新进入工作进展页
forersi list
forersi --session sglang-throughput

# 暂停会话并保留断点与记录，稍后继续运行
forersi stop --session sglang-throughput
forersi resume --session sglang-throughput`,
      },
    },
  },
};

/* Three Balanced Example Workspace Sessions */
window.FORERSI_SCENARIOS = [
  {
    id: "inference",
    tab: { en: "Inference optimization (SGLang)", zh: "推理优化（SGLang）" },
    session: "sglang-throughput",
    state: { en: "● Running · 03:05:12", zh: "● 运行中 · 03:05:12" },
    counts: {
      en: ["✓ 4 Mature", "● 1 Experimenting", "○ 1 Not adopted"],
      zh: ["✓ 4 已成熟", "● 1 实验中", "○ 1 未采纳"],
    },
    summary: "workflow: inference · Est. cost $112.60 · 294.0M tok",
    defaultNode: "5",
    goal: {
      en: "Goal: Improve Qwen/Qwen3.5-35B-A3B BF16 output throughput (tok/s) and P95 streaming interactivity across concurrency 1 and 16 on SGLang while preserving GSM8K accuracy.",
      zh: "优化目标：在保持 GSM8K 准确度不变的前提下，提升 SGLang 上 BF16 Qwen/Qwen3.5-35B-A3B 在并发 1 与 16 下的输出吞吐量（tok/s）与 P95 流式交互速度。",
    },
    sidebar: [
      ["global", [["coordinator", true, "gpt-5.4"]]],
      ["explorers", [["explorer-1", true, "#4"], ["explorer-2", true, "#3"], ["explorer-3", false, "#2"], ["explorer-4", true, "#5"]]],
      ["checkers", [["checker-1", true, "review"]]],
      ["experimenters", [["experimenter-1", true, "slot-0"], ["experimenter-2", true, "slot-1"]]],
      ["watchdogs", [["watchdog-1", true, "2 rev"]]],
    ],
    team: {
      cols: {
        en: ["Control & oversight", "Explorers", "Experimenters"],
        zh: ["全局与巡检", "探索池 (Explorers)", "实验池 (Experimenters)"],
      },
      c0: [
        ["✓ coordinator", "gpt-5.4", { en: "Coordinating budgets & branch merge", zh: "统筹预算与分支合流" }, "#253349"],
        ["● watchdog-1", "gpt-5.4 · high", { en: "Curating session knowledge base", zh: "跨分支巡检并整理知识库" }, "#5b4699"],
        ["✓ checker-1", "claude-opus-4-6", { en: "Checking proposals & test parity", zh: "独立核查候选方案与评测口径" }, "#1f6f43"],
      ],
      c1: [
        ["✓ explorer-1", "gpt-5.4", { en: "Concluded #4 CUDA supergraph", zh: "完成 #4 变宽块验超级图结项" }, "#1f6f43"],
        ["● explorer-2", "gpt-5.4", { en: "Testing #3 prefill MoE reduction", zh: "跟进 #3 预填充 MoE 归约实验" }, "#1d5fa3"],
        ["✓ explorer-4", "claude-opus-4-6", { en: "Merged #1 + #4 into trunk #5", zh: "将 #1 与 #4 合流为主干 #5" }, "#1f6f43"],
      ],
      c2: [
        ["● experimenter-1", "gpu-slot-0", { en: "Running StudyChat c16 on #3", zh: "运行 #3 StudyChat 并发 16 评测" }, "#1d5fa3"],
        ["✓ experimenter-2", "gpu-slot-1", { en: "Verified GSM8K & cleanup on #5", zh: "完成 #5 GSM8K 核验与环境清理" }, "#1f6f43"],
      ],
    },
    nodes: [
      {
        id: "0", kind: "mature", x: 18, y: 124, w: 214, h: 74, parents: [],
        card: {
          en: ["#0 Baseline (TP2 BF16)", "Qwen3.5-35B-A3B · c1 & c16", "✓ c16 221.6 tok/s"],
          zh: ["#0 初始基线 (TP2 BF16)", "Qwen3.5-35B-A3B · 并发 1/16", "✓ c16 221.6 tok/s"],
        },
        title: { en: "#0 — Reference SGLang Baseline", zh: "#0 — SGLang 起始评测基线" },
        notes: {
          en: [
            "Established clean reference measurements across concurrency 1 (155.0 tok/s) and concurrency 16 (221.6 tok/s, P95 interactivity 67.7 tok/s).",
            "Prepared shared read-only model weights and repeatable benchmark harness for downstream branches.",
          ],
          zh: [
            "建立并发 1（155.0 tok/s）与并发 16（221.6 tok/s，P95 交互速度 67.7 tok/s）的基准数据。",
            "打通跨分支复用的权重环境与标准化评测脚本。",
          ],
        },
        file: "explorations/0-baseline/progress.md",
        diff: [
          ["h", "@@ Baseline #0 Measurements (StudyChat) @@"],
          ["a", "+ c16 throughput: 221.6 tok/s | p95: 67.7 tok/s"],
          ["a", "+ c1  throughput: 155.0 tok/s | p95: 89.9 tok/s"],
        ],
      },
      {
        id: "1", kind: "mature", x: 266, y: 34, w: 222, h: 74, parents: ["0"],
        card: {
          en: ["#1 Two-tier adaptive MTP", "explorer-1 · speculative step", "✓ c16 234.1 tok/s (+5.6%)"],
          zh: ["#1 两档自适应投机步长", "explorer-1 · 消除规划同步", "✓ c16 234.1 tok/s (+5.6%)"],
        },
        title: { en: "#1 — Two-Tier Adaptive Speculative Step Dispatch", zh: "#1 — 两档自适应投机步长调度" },
        notes: {
          en: [
            "Removed host-side speculative draft planning sync and selected draft depth directly from active batch concurrency.",
            "Improved concurrency-16 throughput by +5.6% and reduced mean inter-token latency by 28.9%.",
          ],
          zh: [
            "移除主机侧草稿规划同步开销，按实时批大小自适应切换两档投机步长。",
            "并发 16 输出吞吐提升 5.6%，平均 token 间延迟下降 28.9%。",
          ],
        },
        file: "python/sglang/srt/speculative/eagle_worker.py",
        diff: [
          ["h", "@@ -218,6 +218,7 @@ def select_spec_steps(batch_size):"],
          ["d", "-   plan = build_host_draft_schedule(batch_size)"],
          ["a", "+   return STEPS_LOW if batch_size <= 2 else STEPS_HIGH"],
        ],
      },
      {
        id: "2", kind: "retired", x: 266, y: 124, w: 222, h: 74, parents: ["0"],
        card: {
          en: ["#2 Static 2K chunked prefill", "explorer-3 · fixed slice", "○ c16 218.9 tok/s (-1.2%)"],
          zh: ["#2 固定 2K 预填充分块", "explorer-3 · 静态切片对照", "○ c16 218.9 tok/s (-1.2%)"],
        },
        title: { en: "#2 — Static 2K Prefill Slice (Not Adopted)", zh: "#2 — 固定 2K 预填充分块（未采纳）" },
        notes: {
          en: [
            "Measured a 1.2% throughput regression at concurrency 16 due to lower MoE grouped-GEMM occupancy on small slices.",
            "Retired cleanly and recorded in Task knowledge so later branches favor decode-aware dynamic pacing.",
          ],
          zh: [
            "实测并发 16 吞吐回退 1.2%，原因是固定窄分块降低了 MoE 分组矩阵乘的算力利用率。",
            "按实测结论归档为未采纳，并将原因记入知识库供后续分支参考。",
          ],
        },
        file: "explorations/2-static-2k-chunk/conclusion.md",
        diff: [
          ["h", "@@ Branch Conclusion: Not Adopted @@"],
          ["d", "- chunk_prefill_size = 2048  # c16: 218.9 tok/s (-1.2%)"],
          ["a", "+ Recorded MoE occupancy floor in knowledge_base/"],
        ],
      },
      {
        id: "3", kind: "active", x: 266, y: 214, w: 222, h: 74, parents: ["0"],
        card: {
          en: ["#3 Prefill MoE reduction", "explorer-2 · fused all-reduce", "● evaluating StudyChat…"],
          zh: ["#3 预填充 MoE 归约融合", "explorer-2 · 通信算子融合", "● 正在评测 StudyChat…"],
        },
        title: { en: "#3 — Fused Prefill MoE Reduction (In Evaluation)", zh: "#3 — 预填充 MoE 归约融合（实验中）" },
        notes: {
          en: [
            "Passed standalone single-layer kernel accuracy check; currently running canonical StudyChat evaluation on gpu-slot-0.",
          ],
          zh: [
            "单算子数值一致性校验已通过，当前正在 gpu-slot-0 上运行 StudyChat 正式评测。",
          ],
        },
        file: "python/sglang/srt/layers/moe/ep_moe.py",
        diff: [
          ["h", "@@ -142,5 +142,6 @@ def forward_prefill_moe(hidden_states):"],
          ["a", "+   return fused_moe_allreduce_epilogue(routed_out, residual)"],
        ],
      },
      {
        id: "4", kind: "mature", x: 522, y: 34, w: 222, h: 74, parents: ["1"],
        card: {
          en: ["#4 Variable-width supergraph", "explorer-1 · CUDA graph", "✓ c16 242.8 tok/s (+9.6%)"],
          zh: ["#4 异构变宽块验超级图", "explorer-1 · 全周期 CUDA 图", "✓ c16 242.8 tok/s (+9.6%)"],
        },
        title: { en: "#4 — Variable-Width Verification CUDA Supergraph", zh: "#4 — 异构变宽块验 CUDA 超级图" },
        notes: {
          en: [
            "Captured target model verification, token acceptance, and next-step draft launch inside one multi-bucket CUDA graph.",
            "Lifted concurrency-16 throughput to 242.8 tok/s (+9.6%) and concurrency-1 P95 interactivity by +39.4%.",
          ],
          zh: [
            "将目标验证、采样接受与下一步草稿前向完整捕获进同一张多桶 CUDA Graph。",
            "并发 16 输出吞吐提升至 242.8 tok/s（+9.6%），单并发 P95 交互速度提升 39.4%。",
          ],
        },
        file: "python/sglang/srt/model_executor/cuda_graph_runner.py",
        diff: [
          ["h", "@@ -302,6 +302,7 @@ class VerifySuperGraphRunner:"],
          ["d", "-   launch_verify(); launch_accept(); launch_draft()"],
          ["a", "+   self.captured_supergraphs[bucket_key].replay()"],
        ],
      },
      {
        id: "5", kind: "mature", x: 774, y: 124, w: 208, h: 74, parents: ["1", "4"],
        card: {
          en: ["#5 Unified trunk (#1 + #4)", "explorer-4 · synthesis", "✓ p95 134.7 tok/s (+98.9%)"],
          zh: ["#5 统一主干合流 (#1 + #4)", "explorer-4 · 方案整合", "✓ p95 134.7 tok/s (+98.9%)"],
        },
        title: { en: "#5 — Synthesized Trunk Combining Adaptive MTP, Supergraph & KV Pacing", zh: "#5 — 整合自适应投机、超级图与 KV 准入的统一主干" },
        notes: {
          en: [
            "Integrated verified speculative supergraph (#4) with decode-aware prefill KV pacing into one clean codebase.",
            "Verified across StudyChat c1, c16 (P95 interactivity 67.7 → 134.7 tok/s) and GSM8K accuracy check.",
          ],
          zh: [
            "将已验证的变宽超级图（#4）与解码优先的 KV 预填充步进策略整合为单一整洁代码库。",
            "双并发档位与 GSM8K 生成质量全部复核通过，并发 16 P95 交互速度从 67.7 提升至 134.7 tok/s。",
          ],
        },
        file: "outputs/sglang-throughput/report.md",
        diff: [
          ["h", "@@ Verified Trunk Comparison vs #0 @@"],
          ["a", "+ c16 output_throughput : 221.6 -> 242.8 tok/s (+9.6%)"],
          ["a", "+ c16 p95_interactivity :  67.7 -> 134.7 tok/s (+98.9%)"],
          ["a", "+ c1  output_throughput : 155.0 -> 170.4 tok/s (+9.9%)"],
          ["a", "+ gsm8k_accuracy        : PASS"],
        ],
      },
    ],
    overviewCols: {
      en: ["Node", "Status", "c16 throughput ↑", "c16 P95 interactivity ↑", "c1 throughput ↑", "GSM8K"],
      zh: ["节点", "状态", "c16 输出吞吐 ↑", "c16 P95 交互速度 ↑", "c1 输出吞吐 ↑", "GSM8K"],
    },
    overviewRows: {
      en: [
        ["#0 Baseline (TP2 BF16)", "Mature", "221.6 tok/s", "67.7 tok/s", "155.0 tok/s", "PASS", false],
        ["#2 Static 2K chunked prefill", "Not adopted", "218.9 tok/s (-1.2%)", "65.4 tok/s", "154.2 tok/s", "—", false],
        ["#1 Two-tier adaptive MTP", "Mature", "234.1 tok/s (+5.6%)", "112.8 tok/s (+66.6%)", "161.4 tok/s (+4.1%)", "PASS", false],
        ["#4 Variable-width supergraph", "Mature", "242.8 tok/s (+9.6%)", "118.4 tok/s (+74.9%)", "166.8 tok/s (+7.6%)", "PASS", false],
        ["#5 Unified trunk (#1 + #4)", "Mature", "242.8 tok/s (+9.6%)", "134.7 tok/s (+98.9%)", "170.4 tok/s (+9.9%)", "PASS", true],
      ],
      zh: [
        ["#0 初始基线 (TP2 BF16)", "已成熟", "221.6 tok/s", "67.7 tok/s", "155.0 tok/s", "通过", false],
        ["#2 固定 2K 预填充分块", "未采纳", "218.9 tok/s (-1.2%)", "65.4 tok/s", "154.2 tok/s", "—", false],
        ["#1 两档自适应投机步长", "已成熟", "234.1 tok/s (+5.6%)", "112.8 tok/s (+66.6%)", "161.4 tok/s (+4.1%)", "通过", false],
        ["#4 异构变宽块验超级图", "已成熟", "242.8 tok/s (+9.6%)", "118.4 tok/s (+74.9%)", "166.8 tok/s (+7.6%)", "通过", false],
        ["#5 统一主干合流 (#1 + #4)", "已成熟", "242.8 tok/s (+9.6%)", "134.7 tok/s (+98.9%)", "170.4 tok/s (+9.9%)", "通过", true],
      ],
    },
    knowledge: {
      en: [
        ["speculative/variable-width-supergraph.md", "Capturing verify, accept, and draft steps in one bucketed CUDA graph removes host-device launch gaps (+9.6% c16 throughput)."],
        ["scheduler/decode-headroom-kv-pacing.md", "Reserving decode page headroom during long-context prefill slices prevents P95 inter-token latency spikes."],
        ["prefill/static-2k-chunk-regression.md", "Fixed 2K prefill chunks under-fill MoE grouped GEMMs on BF16 A100 (#2 retired)."],
      ],
      zh: [
        ["speculative/variable-width-supergraph.md", "将目标验证、接受与草稿前向纳入同一多桶 CUDA Graph，消除小核启动同步间隙（c16 吞吐 +9.6%）。"],
        ["scheduler/decode-headroom-kv-pacing.md", "长上下文预填充分块期间预留解码页余量，避免并发 16 下的尾延迟毛刺。"],
        ["prefill/static-2k-chunk-regression.md", "固定 2K 窄切片导致 A100 BF16 上 MoE 分组矩阵乘利用率不足（#2 已归档，避免后续重复尝试）。"],
      ],
    },
    cost: {
      kpis: {
        en: [["Active runtime", "3h 05m"], ["Experiment compute", "4h 18m (2 GPU slots)"], ["Total tokens", "294.0M (95% cached)"], ["Estimated cost", "$112.60"]],
        zh: [["活跃运行时长", "3 小时 05 分"], ["实验算力耗时", "4 小时 18 分 (双卡并行)"], ["总 Token", "294.0M (缓存率 95%)"], ["估算成本", "$112.60"]],
      },
      rows: [
        ["Explorer (×4)", "912", "184.2M", "$74.10"],
        ["Experimenter (×2)", "428", "96.4M", "$31.20"],
        ["Watchdog (×1)", "24", "8.6M", "$4.35"],
        ["Checker", "19", "4.5M", "$2.70"],
        ["Coordinator", "4", "0.3M", "$0.25"],
      ],
    },
  },

  /* Scenario 2: Kaggle / Algorithm Quickstart on CPU */
  {
    id: "kaggle",
    tab: { en: "Kaggle & algorithms (CPU)", zh: "Kaggle 与算法优化（CPU）" },
    session: "kaggle-house-prices",
    state: { en: "● Completed · 00:09:42", zh: "● 已完成 · 00:09:42" },
    counts: {
      en: ["✓ 4 Mature", "✕ 1 Rejected", "◈ 2 Watchdog reviews"],
      zh: ["✓ 4 已成熟", "✕ 1 已驳回", "◈ 2 份巡查报告"],
    },
    summary: "workflow: default · CPU-only (4 threads) · Est. cost $3.40",
    defaultNode: "4",
    goal: {
      en: "Goal: Minimize 5-fold stratified out-of-fold cv_log_rmse and locked holdout_log_rmse on Kaggle House Prices (local CPU, 10-minute budget) and output a verified submission.csv.",
      zh: "优化目标：在本机 CPU 10 分钟预算内同时降低 Kaggle 房价预测 5 折 cv_log_rmse 与冻结独立留出集 holdout_log_rmse，并产出可直接提交的 submission.csv。",
    },
    sidebar: [
      ["global", [["coordinator", false, "claude"]]],
      ["explorers", [["explorer-1", false, "#3"], ["explorer-2", false, "#4"]]],
      ["checkers", [["checker-1", false, "review"]]],
      ["experimenters", [["experimenter-1", false, "cpu-4t"]]],
      ["watchdogs", [["watchdog-1", false, "2 rev"]]],
    ],
    team: {
      cols: {
        en: ["Control & oversight", "Explorers", "Experimenters"],
        zh: ["全局与巡检", "探索池 (Explorers)", "实验池 (Experimenters)"],
      },
      c0: [
        ["✓ coordinator", "claude-sonnet", { en: "10m quickstart sprint completed", zh: "已完成 10 分钟快速迭代闭环" }, "#253349"],
        ["✓ watchdog-1", "claude-opus", { en: "Suggested log-skew + GBDT blend (#4)", zh: "建议结合偏态特征与树模型融合 (#4)" }, "#5b4699"],
        ["✓ checker-1", "gpt-5.4", { en: "Verified fold-isolated preprocessing", zh: "核查特征编码严格限制在训练折内" }, "#1f6f43"],
      ],
      c1: [
        ["✓ explorer-1", "claude-sonnet", { en: "Engineered domain ratios & Ridge (#1)", zh: "构建面积/房龄交互特征与正则回归 (#1)" }, "#1f6f43"],
        ["✓ explorer-2", "claude-sonnet", { en: "Out-of-fold Ridge + CatBoost/LGBM (#4)", zh: "完成折外线性模型与梯度提升树融合 (#4)" }, "#1f6f43"],
      ],
      c2: [
        ["✓ experimenter-1", "local-cpu", { en: "5-fold CV + holdout + submission.csv", zh: "运行 5 折验证、留出集复核与提交文件校验" }, "#1f6f43"],
      ],
    },
    nodes: [
      {
        id: "0", kind: "mature", x: 24, y: 124, w: 214, h: 74, parents: [],
        card: {
          en: ["#0 Ridge Baseline", "frozen 80/20 + 5-fold split", "✓ holdout 0.1462"],
          zh: ["#0 Ridge 起始基线", "冻结 80/20 留出集与 5 折", "✓ holdout 0.1462"],
        },
        title: { en: "#0 — Leak-Free Ridge Baseline & Frozen Split", zh: "#0 — 零泄漏 Ridge 基线与冻结数据集切分" },
        notes: {
          en: [
            "Froze stratified 80/20 holdout indices and 5-fold development splits; established 0.1448 CV and 0.1462 holdout log-RMSE in 1.8s on CPU.",
          ],
          zh: [
            "冻结 80/20 分层留出集与 5 折开发集索引，本机 CPU 耗时 1.8 秒跑出 0.1448 CV 与 0.1462 留出集起始基线。",
          ],
        },
        file: "train_and_eval.py",
        diff: [
          ["h", "@@ Frozen Split & Baseline Pipeline @@"],
          ["a", "+ cv_log_rmse = 0.1448 | holdout_log_rmse = 0.1462"],
          ["a", "+ submission.csv : 1,459 valid rows (1.8s on CPU)"],
        ],
      },
      {
        id: "1", kind: "mature", x: 278, y: 38, w: 224, h: 74, parents: ["0"],
        card: {
          en: ["#1 Domain features & skew", "total SF, age & Box-Cox", "✓ holdout 0.1241 (-15.1%)"],
          zh: ["#1 领域交互特征与偏态校正", "总面积、房龄与偏态变换", "✓ holdout 0.1241 (-15.1%)"],
        },
        title: { en: "#1 — Structural Area Ratios & Fold-Local Skew Transforms", zh: "#1 — 房屋面积/房龄领域特征与折内偏态校正" },
        notes: {
          en: [
            "Added total square footage, quality×area interactions, and fold-fitted Box–Cox skew transforms, lowering holdout log-RMSE from 0.1462 to 0.1241.",
          ],
          zh: [
            "构建地上地下总面积、品质×面积交叉项及严格折内拟合的偏态变换，留出集误差从 0.1462 降至 0.1241。",
          ],
        },
        file: "features.py",
        diff: [
          ["h", "@@ Fold-Local Feature Pipeline @@"],
          ["a", "+ df['TotalSF'] = df['TotalBsmtSF'] + df['1stFlrSF'] + df['2ndFlrSF']"],
          ["a", "+ skew_transformer.fit(X_train_fold)  # never fitted on val/holdout"],
        ],
      },
      {
        id: "2", kind: "rejected", x: 278, y: 208, w: 224, h: 74, parents: ["0"],
        card: {
          en: ["#2 Global target encoding", "fitted before KFold.split", "✕ Rejected (fold leakage)"],
          zh: ["#2 全量邻域目标编码", "切分前拟合均值", "✕ 审查驳回（跨折泄漏）"],
        },
        title: { en: "#2 — Rejected by Checker: Target Encoding Fitted Outside Folds", zh: "#2 — 审查驳回：在交叉验证切分前计算了全局目标均值" },
        notes: {
          en: [
            "Checker detected Neighborhood mean target encoding computed prior to KFold splitting and asked Explorer-2 to move encoding strictly inside each fold.",
          ],
          zh: [
            "Checker 检出 Neighborhood 目标均值编码在 KFold 切分前计算，驳回该提交并要求改为严格折内拟合。",
          ],
        },
        file: "checker/review_node_2.md",
        diff: [
          ["h", "@@ Checker Review: Fold-Isolation Violation @@"],
          ["d", "- df['NeighMean'] = df.groupby('Neighborhood')[y].mean()"],
          ["a", "+ Move smoothed target encoder inside KFold loop."],
        ],
      },
      {
        id: "3", kind: "mature", x: 540, y: 124, w: 214, h: 74, parents: ["1"],
        card: {
          en: ["#3 Fold-isolated GBDT", "LightGBM + CatBoost OOF", "✓ holdout 0.1186 (-18.9%)"],
          zh: ["#3 折内梯度提升树建模", "LightGBM + CatBoost", "✓ holdout 0.1186 (-18.9%)"],
        },
        title: { en: "#3 — Regularized LightGBM & CatBoost on Engineered Features", zh: "#3 — 基于领域特征的正则化梯度提升树" },
        notes: {
          en: [
            "Captured non-linear neighborhood and age interactions on CPU in 6.4s per 5-fold run, improving holdout log-RMSE to 0.1186.",
          ],
          zh: [
            "本机 4 线程 CPU 单次评测耗时 6.4 秒，捕捉非线性交互关系，留出集误差进一步降至 0.1186。",
          ],
        },
        file: "models_gbdt.py",
        diff: [
          ["h", "@@ CPU 4-Thread GBDT Evaluation (6.4s) @@"],
          ["a", "+ cv_log_rmse = 0.1172 | holdout_log_rmse = 0.1186"],
        ],
      },
      {
        id: "4", kind: "mature", x: 786, y: 124, w: 196, h: 74, parents: ["1", "3"],
        card: {
          en: ["#4 OOF Ridge + GBDT blend", "best_submission.csv", "✓ holdout 0.1142 (-21.9%)"],
          zh: ["#4 折外线性与树模型融合", "best_submission.csv", "✓ holdout 0.1142 (-21.9%)"],
        },
        title: { en: "#4 — Out-of-Fold Linear + GBDT Ensemble & Verified Submission", zh: "#4 — 折外正则线性模型与树模型融合及提交文件导出" },
        notes: {
          en: [
            "Blended fold-isolated Ridge/ElasticNet predictions (#1) with GBDT predictions (#3) using weights fitted strictly on out-of-fold predictions.",
            "Lowered holdout log-RMSE by 21.9% (0.1462 → 0.1142) and exported verified best_submission.csv.",
          ],
          zh: [
            "仅在开发集折外预测上拟合融合权重，结合线性外推能力（#1）与树模型非线性分裂（#3）。",
            "独立留出集误差整体降低 21.9%（0.1462 → 0.1142），导出通过格式校验的 best_submission.csv。",
          ],
        },
        file: "outputs/kaggle-house-prices/report.md",
        diff: [
          ["h", "@@ Final CPU Quickstart Summary (9m 42s) @@"],
          ["a", "+ cv_log_rmse      : 0.1448 -> 0.1131 (-21.9%)"],
          ["a", "+ holdout_log_rmse : 0.1462 -> 0.1142 (-21.9%)"],
          ["a", "+ best_submission.csv : 1,459 valid positive rows ready to submit"],
        ],
      },
    ],
    overviewCols: {
      en: ["Node", "Status", "5-fold cv_log_rmse ↓", "holdout_log_rmse ↓", "Eval time", "submission.csv"],
      zh: ["节点", "状态", "5 折 cv_log_rmse ↓", "留出集 holdout_log_rmse ↓", "单次评测耗时", "submission.csv"],
    },
    overviewRows: {
      en: [
        ["#0 Ridge Baseline", "Mature", "0.1448", "0.1462", "1.8s", "VALID", false],
        ["#2 Global target encoding", "Rejected", "— (leakage)", "—", "—", "—", false],
        ["#1 Domain features & skew", "Mature", "0.1229 (-15.1%)", "0.1241 (-15.1%)", "2.4s", "VALID", false],
        ["#3 Fold-isolated GBDT", "Mature", "0.1172 (-19.1%)", "0.1186 (-18.9%)", "6.4s", "VALID", false],
        ["#4 OOF Ridge + GBDT blend", "Mature", "0.1131 (-21.9%)", "0.1142 (-21.9%)", "8.1s", "VALID", true],
      ],
      zh: [
        ["#0 Ridge 起始基线", "已成熟", "0.1448", "0.1462", "1.8s", "有效", false],
        ["#2 全量邻域目标编码", "已驳回", "— (跨折泄漏)", "—", "—", "—", false],
        ["#1 领域交互特征与偏态校正", "已成熟", "0.1229 (-15.1%)", "0.1241 (-15.1%)", "2.4s", "有效", false],
        ["#3 折内梯度提升树建模", "已成熟", "0.1172 (-19.1%)", "0.1186 (-18.9%)", "6.4s", "有效", false],
        ["#4 折外线性与树模型融合", "已成熟", "0.1131 (-21.9%)", "0.1142 (-21.9%)", "8.1s", "有效", true],
      ],
    },
    knowledge: {
      en: [
        ["features/structural-area-interactions.md", "Combining basement + 1st/2nd floor SF with overall quality captures primary log-price variance across both linear and tree models."],
        ["validation/fold-local-transforms.md", "Keep skew statistics, target encoders, and outlier filtering strictly inside training folds so CV tracks locked holdout within 0.0015."],
      ],
      zh: [
        ["features/structural-area-interactions.md", "总建筑面积与整体建造品质的组合特征在线性模型与树模型上均带来最显著的泛化增益。"],
        ["validation/fold-local-transforms.md", "偏态参数、目标编码与异常点过滤严格限制在训练折内部后，5 折 CV 与独立留出集走势高度一致。"],
      ],
    },
    cost: {
      kpis: {
        en: [["Active runtime", "9m 42s"], ["Experiment compute", "28s (local 4-thread CPU)"], ["Total tokens", "8.4M"], ["Estimated cost", "$3.40"]],
        zh: [["活跃运行时长", "9 分 42 秒"], ["实验算力耗时", "28 秒 (本机 4 线程 CPU)"], ["总 Token", "8.4M"], ["估算成本", "$3.40"]],
      },
      rows: [
        ["Explorer (×2)", "34", "5.8M", "$2.35"],
        ["Experimenter (×1)", "14", "1.6M", "$0.55"],
        ["Checker", "6", "0.6M", "$0.30"],
        ["Watchdog (×1)", "2", "0.3M", "$0.15"],
        ["Coordinator", "2", "0.1M", "$0.05"],
      ],
    },
  },

  /* Scenario 3: Workflow Layer (--workflow rsi-default) */
  {
    id: "rsi",
    tab: { en: "Workflow evolution (rsi-default)", zh: "工作流演进（rsi-default）" },
    session: "rsi-inference",
    state: { en: "● Completed · reusable workflow saved", zh: "● 已完成 · 已产出可复用工作流目录" },
    counts: {
      en: ["✓ 3 Mature", "○ 1 Not adopted"],
      zh: ["✓ 3 已成熟", "○ 1 未采纳"],
    },
    summary: "workflow: rsi-default · 1 Coordinator · 1 Supervisor · 1 Checker",
    defaultNode: "3",
    goal: {
      en: "Goal: Audit prior inference task trajectories, refine workflow hooks and role prompts in isolated candidate directories, validate on a real task run, and deliver a reusable --workflow <dir>.",
      zh: "优化目标：结合前序推理优化会话的运行记录定位工作流短板，在独立目录重构候选工作流并在真实任务上验证，交付可直接通过 --workflow <dir> 复用的工作流目录。",
    },
    sidebar: [
      ["global", [["coordinator", false, "opus-4-6"]]],
      ["supervisors", [["supervisor-1", false, "#3"]]],
      ["checkers", [["checker-1", false, "gpt-5.4"]]],
    ],
    team: {
      cols: {
        en: ["Control", "Supervisor", "Independent Checker"],
        zh: ["全局统筹", "Supervisor（编写与验证工作流）", "Checker（独立终审）"],
      },
      c0: [
        ["✓ coordinator", "claude-opus-4-6", { en: "Clarified validation task & budgets", zh: "明确验证任务与资源预算" }, "#253349"],
      ],
      c1: [
        ["✓ supervisor-1", "claude-opus-4-6 · high", { en: "Refined workflow.py & validated on inner run", zh: "重构候选工作流并在真实会话上验证" }, "#5b4699"],
      ],
      c2: [
        ["✓ checker-1", "gpt-5.4 · high", { en: "Verified workflow code & inner task gains", zh: "独立核查工作流代码与内层任务实测增益" }, "#1f6f43"],
      ],
    },
    nodes: [
      {
        id: "0", kind: "mature", x: 28, y: 124, w: 224, h: 74, parents: [],
        card: {
          en: ["#0 workflows/inference", "read-only starting workflow", "✓ registered baseline"],
          zh: ["#0 内置 inference 工作流", "只读起始工作流快照", "✓ 已登记起始基线"],
        },
        title: { en: "#0 — Snapshot of Built-in Inference Workflow", zh: "#0 — 内置 Inference 工作流起始快照" },
        notes: {
          en: [
            "Registered workflow.py, prompts/, and knowledge_base/ as #0 and audited prior session logs to identify recurring cold-start and multi-change bundling waste.",
          ],
          zh: [
            "将 workflow.py、prompts/ 与 knowledge_base/ 登记为 #0，并通过分析前序运行记录定位冷启动重测与多改动混绑等共性耗时瓶颈。",
          ],
        },
        file: "workspaces/0-inference-baseline/workflow.py",
        diff: [
          ["h", "@@ Recurring Bottlenecks Identified Across Runs @@"],
          ["a", "+ 1. Heavy canonical benchmarks ran before cheap single-component checks."],
          ["a", "+ 2. Complementary mature branches waited too long before trunk synthesis."],
        ],
      },
      {
        id: "1", kind: "retired", x: 300, y: 44, w: 234, h: 74, parents: ["0"],
        card: {
          en: ["#1 Verbose prompt checklist", "long static prompt rules", "○ Not adopted (+58% prompt)"],
          zh: ["#1 冗长提示词规则清单", "堆叠静态文本约束", "○ 未采纳（提示词膨胀 58%）"],
        },
        title: { en: "#1 — Verbose Prompt Checklist (Not Adopted)", zh: "#1 — 堆叠长篇提示词清单（未采纳）" },
        notes: {
          en: [
            "Bloated standing system prompts without enforcing validation deterministically; replaced by clean Python validation hooks in #2.",
          ],
          zh: [
            "单纯拉长常驻提示词既增加上下文开销又缺乏确定性保障，因此在 #2 中改为简洁的 Python 校验钩子。",
          ],
        },
        file: "explorations/1-verbose-prompts/conclusion.md",
        diff: [
          ["h", "@@ Replaced by Deterministic Python Hooks in #2 @@"],
          ["d", "- 110 lines of repetitive prompt reminders in system.j2"],
        ],
      },
      {
        id: "2", kind: "mature", x: 300, y: 198, w: 234, h: 74, parents: ["0"],
        card: {
          en: ["#2 Shared warm harness & hooks", "validate_experiment_report", "✓ faster screening"],
          zh: ["#2 共享热底座与校验钩子", "validate_experiment_report", "✓ 加速分层验证"],
        },
        title: { en: "#2 — Clean Validation Hooks & Shared Warm Evaluation Flow", zh: "#2 — 代码级校验钩子与共享热评测流程" },
        notes: {
          en: [
            "Moved measurement parity checks into validate_experiment_report() and structured minute-0 shared warm harness preparation.",
          ],
          zh: [
            "在 validate_experiment_report() 中落实简洁的数据完整性校验，并规范开局共享热评测环境准备。",
          ],
        },
        file: "workspaces/2-warm-harness-hooks/workflow.py",
        diff: [
          ["h", "@@ class RefinedInferenceWorkflow(InferenceWorkflow): @@"],
          ["a", "+ def validate_experiment_report(self, item, report):"],
          ["a", "+     verify_sample_parity(self.pool.baseline(), report)"],
          ["a", "+     return super().validate_experiment_report(item, report)"],
        ],
      },
      {
        id: "3", kind: "mature", x: 594, y: 124, w: 266, h: 74, parents: ["2"],
        card: {
          en: ["#3 Validated reusable workflow", "forersi --workflow <dir>", "✓ promoted after real run"],
          zh: ["#3 实测定稿可复用工作流目录", "forersi --workflow <dir>", "✓ 真实会话验证通过"],
        },
        title: { en: "#3 — Validated Candidate Workflow Ready for Reuse", zh: "#3 — 经真实任务会话验证的可复用工作流目录" },
        notes: {
          en: [
            "Validated on a live inner SGLang task session, demonstrating faster iteration turnaround and cleaner branch synthesis.",
            "Saved as a self-contained mature workflow directory loadable directly via forersi --workflow <dir>.",
          ],
          zh: [
            "在真实 SGLang 任务会话中完成验证，显著缩短单轮验证耗时并加快有效分支合流。",
            "经 Checker 独立审查后保存为自包含的工作流目录，后续可直接通过 forersi --workflow <dir> 复用。",
          ],
        },
        file: "workspaces/3-refined-inference/workflow.py",
        diff: [
          ["h", "@@ Standalone Reuse Command @@"],
          ["a", "+ forersi --session next-run \\"],
          ["a", "+   --workflow ./workspaces/3-refined-inference \\"],
          ["a", "+   --task tasks/inference/sglang-throughput.md"],
        ],
      },
    ],
    overviewCols: {
      en: ["Candidate Workflow", "Status", "Prompt footprint", "Validation hook", "Inner task validation"],
      zh: ["候选工作流节点", "状态", "常驻提示词体积", "代码校验钩子", "真实任务验证结果"],
    },
    overviewRows: {
      en: [
        ["#0 workflows/inference", "Mature", "100% (baseline)", "Default", "Reference baseline", false],
        ["#1 Verbose prompt checklist", "Not adopted", "+58%", "None", "Skipped (superseded by #2)", false],
        ["#2 Shared warm harness & hooks", "Mature", "-15%", "validate_experiment_report", "Local & smoke verified", false],
        ["#3 Validated reusable workflow", "Mature", "-18%", "Parity + synthesis flow", "Faster convergence on live run", true],
      ],
      zh: [
        ["#0 内置 inference 工作流", "已成熟", "100% (起始基线)", "默认", "起始参考基线", false],
        ["#1 冗长提示词规则清单", "未采纳", "+58%", "无", "已由 #2 机制替代", false],
        ["#2 共享热底座与校验钩子", "已成熟", "-15%", "validate_experiment_report", "本地加载与快筛通过", false],
        ["#3 实测定稿可复用工作流目录", "已成熟", "-18%", "数据完整性 + 合流机制", "真实会话验证收敛更快", true],
      ],
    },
    knowledge: {
      en: [
        ["meta-knowledge/hooks-over-prompt-walls.md", "Enforce deterministic measurement invariants in workflow.py validation hooks while keeping standing role prompts concise."],
        ["meta-knowledge/warm-screening-funnel.md", "Preparing a shared warm harness once up front lets Explorers discard weak ideas in seconds before full benchmarks."],
      ],
      zh: [
        ["meta-knowledge/hooks-over-prompt-walls.md", "确定性的数据与状态校验应放在 workflow.py 钩子中执行，让常驻提示词保持简明清晰。"],
        ["meta-knowledge/warm-screening-funnel.md", "开局一次性备好跨分支共享热环境，能用轻量快筛低成本排除无效改动。"],
      ],
    },
    cost: {
      kpis: {
        en: [["Workflow", "--workflow rsi-default"], ["Roles", "Coordinator · Supervisor · Checker"], ["Total tokens", "31.5M"], ["Estimated cost", "$26.90"]],
        zh: [["运行工作流", "--workflow rsi-default"], ["角色配置", "Coordinator · Supervisor · Checker"], ["总 Token", "31.5M"], ["估算成本", "$26.90"]],
      },
      rows: [
        ["Supervisor", "68", "30.0M", "$24.80"],
        ["Checker", "9", "1.4M", "$1.92"],
        ["Coordinator", "3", "0.1M", "$0.18"],
      ],
    },
  },
];
