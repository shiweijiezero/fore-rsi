<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# ForeRSI 代码规范

[English](code-style.md) | 简体中文

本文规定 ForeRSI 的子包边界、模块排布、类型与并发契约、Rust 终端与 SQLite 存储边界、函数注释、工作流 `.j2` 提示词，以及零新增单测的验证标准。

面向人类读者的文档写作标准见 [docs/doc-style_zh.md](doc-style_zh.md)；代码自查与 PR 评审标准见 [docs/code-review_zh.md](code-review_zh.md)；本地环境与验证命令见[贡献指南](../CONTRIBUTING_zh.md)。

## 子包职责与单一自然归属

保持 `src/forersi/` 与 `terminal/` 层次清晰，每一份可变状态只归属唯一自然宿主：

- 顶层入口收敛：`src/forersi/` 根目录只保留程序入口、共享配置、日志初始化、延迟加载的公开 SDK（`__init__.py`）与 PEP 561 类型标记（`py.typed`），子系统实现全部放入对应子包（目录表见[贡献指南](../CONTRIBUTING_zh.md)）。
- 跨工作流中立边界：`workflow_runtimes/` 保持跨工作流中立，不混入特定仓库的业务策略；`agent_runtimes/` 保持为四大原生 CLI 的薄适配层；`ui/tui/` 与 `ui/web/` 只读读取会话存储；不在 `terminal/vendor/` 上游源码内编写 ForeRSI 业务逻辑。
- 内置工作流内聚：`src/forersi/workflows/` 下每个内置工作流包各自声明 `workflow_name` 并维护同级 `README.md`，包内集中放置入口源码、状态驱动、工具定义与 `prompts/`，通过 `BaseWorkflow.knowledge` 挂载顶层只读知识包。
- 回环 MCP 职责：本地回环 MCP 工具只用于事务性工作流状态流转、跨工作组唤醒和共享存储写入；角色原生 CLI 自带的命令执行与文件读写不再重复包装。

重构或删除代码前先查 `git log -S/-L`、相关 GitHub Issue / PR 与内置 `knowledge/` 记录，守住跨平台进程树清理、四后端协议与压缩计费、配额切槽、CoW 隔离及 `< 1 ms` `runtime/active_workflow.json` 回滚等物理保护。

代码改动与中英文文档在同一轮同步打磨，从新用户视角通读更新页面，保证十秒能读懂且命令可直接跑通。替换旧路径时配合全仓 `rg` 与 `ty check` 一次性做净减法，删净旧函数、兼容垫片、失效 `__all__` 导出与空 `__pycache__` 目录。

## 研读框架官方教程与原生惯用模式

动手编写、重构或审查代码前，先系统研读目标语言标准库与所涉框架当前主版本的官方系统教程和架构指南，并对外部模型、CLI 或接口行为做极小成本的一手验证，不凭模糊印象手搓私有方言或用猴子补丁篡改框架私有方法：

| 技术栈 | ForeRSI 推荐的官方原生写法 | 需要拒绝或顺手重构的反模式 |
| --- | --- | --- |
| Python 3.13 | `dataclass(frozen=True, slots=True)`、`typing.Protocol` 结构接口、显式 `__all__` 配合 PEP 8 `_name` 模块私有边界 | 单一消费方的多层抽象基类、跨模块传递平行可变字典，或把顺次逻辑切碎成单调用方微包装 |
| Textual 8 | 独立 `.tcss` 样式表、`reactive` 属性配 `watch_*`、通过 `dismiss` 返回结果的泛型 `ModalScreen[T]`，以及用 `@work` 后台读取磁盘与 SQLite | 猴子补丁覆写 Textual 私有方法、主事件循环同步轮询 SQLite 全量重建组件树，或靠切分按钮字符串前缀分发事件 |
| Pydantic v2 与 SQLite | 在边界与 JSON 列统一使用 `BaseModel` 和 `TypeAdapter` 校验序列化，配合 WAL 模式事务 | 多处重复手写字典字段容错转换与重复的连接锁包装 |
| Jinja2 与可视化 | 提示词与结构化长文本统一走 Jinja2 模板继承（`extends`、`include`）与宏渲染；界面或图表改动后亲眼读取 `1440px` 与 `375px` 真实渲染图 | 在 Python 代码里手拼几百行自然语言提示词，或只看退出码不看真实渲染画面 |
| Rust（`terminal/`） | Tokio 取消安全的持久化流式读取缓冲区与 Serde 派生协议结构 | 持同步 `MutexGuard` 跨越 `.await` 挂起点，或往 `terminal/vendor/` 塞业务逻辑 |

## 工程品味准则（Ousterhout、Hickey、Torvalds/Carmack）

重构与模块设计遵循三条具体工程原则，而非空泛的风格提醒：

- **深模块与薄接口（John Ousterhout）**：把复杂机制（如硬件探针、并发等待队列与 Cookie 进程回收）收敛在极简稳定的接口之后；拒绝浅层透传包装、跨边界泄露内部状态以及把复杂度推给调用方的开关堆叠。
- **解缠单一归属状态（Rich Hickey）**：每份可变状态只归唯一自然宿主，纯校验/对齐逻辑与 I/O、并发调度清楚分离；发现缠绕耦合时直接拆清结构，而非在旧泥潭外继续打补丁。
- **数据结构优先、平铺控制流与果断做减法（Linus Torvalds / John Carmack）**：用干净的数据结构消除特殊分支，保持主路径平铺直白、一眼可读；替换旧架构时一次性删净死代码、废弃参数与兼容垫片。

## 核心逻辑置顶与模块内聚

每个文件按“先主干、后细节”自顶向下排布，让读者打开第一屏就能看清主流程：

1. SPDX 许可证头与简明交代模块唯一归属职责的 docstring。
2. 模块导入、常量与强类型领域数据结构（优先使用 `dataclass(frozen=True, slots=True)`、Pydantic 模型或 `typing.Protocol` 结构接口，避免裸字典或引发循环导入的深层抽象基类）。
3. 核心有状态类与公开入口函数，将只读查询方法与状态变更方法清晰分开。
4. 阶段实现函数、SQL 读写与序列化、异常回滚清理与纯计算辅助函数。

类内部与文件拆分遵循正交职责，不设死板行数门槛：

- 主公开入口置顶：把 `__init__` 与主公开入口放在最上方，内部阶段辅助方法与格式化函数放在下方。
- 清晰命名与 PEP 8 私有边界：使用完整清晰的英文领域命名。模块内部私有的辅助函数、常量与类属性（如 `self._lock`）遵循 PEP 8 使用单前导下划线 `_name`，与显式 `__all__` 公开契约清楚分开。
- 用显式参数替代布尔拼盘：消除位置布尔参数和多布尔状态组合，改用关键字参数或正交生命周期枚举。
- 按正交职责拆分：一起演进的状态机与生命周期留在同一个单一归属模块内；仅在职责正交时拆分文件（如排班调度与 `StateGraph` 驱动分离、SQLite 存储与只读界面分离）。
- 拒绝浅层切碎与转发空壳：不按任意行数或参数上限把顺次逻辑切成单调用方微函数，不在宿主类留单行转发垫片，不跨模块传平行可变字典，也不让子模块反向回调宿主。
- 简洁并非压缩：行数减少来自删掉冗余包装、死分支与过期垫片，而非牺牲可读性。不把无关赋值硬挤在一行，不写超长嵌套单行推导式，也不删交代不变量的注释与 docstring。

## 并发、SQLite 事务与内置 Rust 终端边界

- 入口一次解析，故障直接暴露：命令行参数冲突统一在 `cli/validation.py` 拦截并返回退出码 `2`。正常结果写标准输出，用法错误写标准错误，诊断日志走 `from loguru import logger`。MCP 参数需当轮修正时抛 `ToolError`，绝不用宽泛 `except` 掩盖契约破坏。
- 结构化并发与有界等待：在同一词法作用域内申请并对称回收子进程树、文件锁、临时工作树与回环服务。所有轮询、重连与清理等待同时绑定单调时钟截止时间与取消信号，不在 `async def` 协程内直接调阻塞子进程或重 I/O。
- SQLite 本地并发契约：`lineage.sqlite3` 与会话管理连接统一在事务外开启 `WAL` 日志模式、`synchronous=NORMAL`、显式忙等待超时与外键约束。含写操作的事务使用立即写锁避免读写升级死锁，及时关闭只读游标以免阻塞 WAL 检查点。
- Rust `terminal/` 取消安全与跨平台 IPC：多路复用循环读取套接字或管道时使用持久化缓冲区并在对端关闭时校验半截断帧，同步 `MutexGuard` 绝不跨越 `.await`。清理陈旧端点前先核验连接活性与归属标识（Unix 的 `dev/ino` 或 Windows 实例标记），确保崩溃恢复幂等。

## 函数注释与 ASCII 流程图

### 函数 docstring

好代码靠清晰的领域命名、强类型和平直控制流自解释。不要给简短直观的小函数机械套满“目的、调用方、副作用、回滚”四要素八股 docstring，也不要在注释里硬写一改就过期的调用方名单（`Called by ...`）。

英文 docstring 只留给公开接口，以及代码语法本身表达不出来的关键契约：跨模块输入输出不变量、加锁顺序、事务释放边界、取消与回滚保障，以及删掉就会复发的非直觉物理防坑原因。

### 多阶段 ASCII 流程图

多阶段工作流、状态图驱动循环、角色回合提交循环、跨进程握手以及会话启停与回滚主干函数，在 docstring 中保留一张紧凑的 ASCII 流程图（`-->`、`+--`、`+->`），让读者几秒内看清全局顺序与异常回滚分支：

```python
async def run_new_workflow(config: Config, terminal: TuiRunner, arguments: Sequence[str]) -> None:
    """Validate a new session, prepare CLI credentials, and start the detached workflow host.

    Startup flow:
        lock session name --> validate workflow & unused session/terminal records
                          --> install & authenticate selected CLI backend on foreground TTY
                          --> start terminal server --> bind storage --> prepare Work progress pane
                          --> spawn detached host --> wait for workflow.json --> release lock
        [any startup error] --> stop newly started terminal & unbind storage (rollback_failed_launch)
    """
```

### 函数内注释

在关键阶段切换、锁范围变化和异常恢复分支前加简短英文 `# Stage:` 注释，点明单看语法看不出来的先后依赖与历史物理约束；不逐行复述语法，不写与已删旧代码的对比或评审对话记录。

## 工作流 `.j2` 提示词与内置知识

工作流 `.j2` 模板和随包分发的 `knowledge/` 都是可执行的工作流源码：

- 缓存与当轮分离：`system.j2` 只放长期稳定的角色职责、目录约定与状态契约以命中提示词缓存；每轮 `<step>.j2` 只给当轮现场路径、提交结构与平实的因果判断原则。
- 正向预期代替负面禁令墙：任务书、阶段提示与交接简报优先写清解决谁的问题、达标标准、看似合规实则偏离价值的捷径，以及对照目标和预算的健康节奏。在易跑偏起点引导先简短复述目标与易踩捷径；面对锁、计费、只读隔离与不可逆外部操作，平实写明所保护的物理不变量。
- 单一真源归口：通用机制原则统一收敛在 `workflow_runtimes/standards/`，领域参考资料与方法论条目放进 `knowledge/`，确定性状态守卫写进工作流 Python 代码，不在通用提示词里硬编码单次个案补丁、魔法数字或特定后端文件名。

## 验证标准：简单实用的真实端到端与完整模块逻辑核查（零新增单测）

ForeRSI 坚持高信噪比验证，拒绝表面测试泡沫：

- 不新增孤立单元测试：日常开发与重构不往 `tests/` 新增针对内部函数或单个类的单元测试，不手搓假 JSON 或假流数据，不打内部 `Mock`，也不写源码文本正则断言。
- 开发期真数据一次性探针：调试日志解析、谱系存储、终端复用或提示词渲染时，直接对真实会话目录、`lineage.sqlite3` 副本或真实子进程跑 `< 2 s` 一次性探针，验证后立即删净。
- 简单实用的端到端主链路：`uv run --no-sync python scripts/verify_local.py` 构建真实 wheel 并在仓库外沙盒跑通 CLI、回环 MCP、SQLite/Git 谱系、`runtime/active_workflow.json` 回滚、终端生命周期与报表渲染（零商业 API 消耗，所有等待带硬超时），随代码简化同步清理过时测试。
- 完整模块因果逻辑核查：通读磁盘上的修改模块与上下游调用链，推演四后端、三操作系统及各会话生命周期模式（`run`、连接、待命、恢复与 `--reference`）的完整状态流转。自查、`Checker` 与 PR 评审不要求补单测，发现多余单测须要求删净。
