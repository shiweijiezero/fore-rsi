<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# 用命题式标题直接写明核心机制与验证收益

在标题下方用一到两句平实语言概括解决的问题、核心机制与适用前提，供 `rebuild_knowledge_index()` 在一毫秒内自动提取生成 `index.md`。

## 动机

说明该子问题在真实任务中的耗时或损失占比、既有直观做法卡在哪里，以及理论可挖掘的收益空间。

## 适用场景

写明适用的任务形态、数据或负载规模、软硬件与框架前置条件、可观测剖析信号，以及会导致负迁移的反例工况。

## 原理与分析

先用两到四句平实语言建立整体心智模型再给出核心数学公式，所有数学符号与张量维度在首次出现时于紧邻正文中点明物理或代数含义，并在用到特定文献定理、基线数据或上游源码机制处自然标注 [1]。

## 方法与实现

写明模块接入边界、硬正确性不变量与精炼核心接口骨架（约 60 至 80 行以内），不在主文档内混塞几百行业务源码或长串文件路径表。代码定位与版本坐标放入独立配套文件 `./<slug>/code_refs.md`（公开包记录固定 commit、仓内相对路径与核心符号；私有包与场内知识记录项目或工作区相对路径、版本摘要与函数符号），确有独立验证价值时在 `./<slug>/` 下按需选配 `< 15 s` 可运行探针 `./<slug>/verify_probe.py` 或算子源码（公开源码开头带 Apache-2.0 SPDX 许可证头，不强制凑数空壳脚本，也不建操作系统软链接）；公开卡片需关联私有本地代码时，直接放入 Git 忽略的 `local/knowledge/<pkg>/<category>/<slug>/` 叠加目录即可。

```python
def tiled_prefix_sum(values: list[float], tile_size: int) -> list[float]:
    if tile_size <= 0:
        raise ValueError("tile_size must be positive")
    running = 0.0
    out: list[float] = []
    for start in range(0, len(values), tile_size):
        for item in values[start : start + tile_size]:
            running += item
            out.append(running)
    return out


def verify_invariants() -> None:
    sample = [1.5, -0.5, 2.25, 0.75, -1.0]
    assert tiled_prefix_sum(sample, tile_size=2) == [1.5, 1.0, 3.25, 4.0, 3.0]
    assert tiled_prefix_sum([], tile_size=4) == []
    try:
        tiled_prefix_sum(sample, tile_size=0)
    except ValueError:
        pass
    else:
        raise AssertionError("Expected ValueError on non-positive tile_size")


if __name__ == "__main__":
    verify_invariants()
```

## 实验环境与任务设定

结构化记录得出实验结论的任务目标、数据集或负载分布、规模、软硬件版本与强对比基线设定 [1, 2]，不写节点编号时间流水账。

## 效果与边界

给出对照强基线的定量指标变化（如实区分本场实验数据与上游文献或基准报告数据 [1]）、额外代价，以及收益衰减或反转的定量边界。

## 常见坑与排查

记录复现与跨场景迁移中最易踩的隐蔽工程坑 [2]、边界保护细节，以及已证伪相近死路的具体物理死因。

## 相关工作与知识关联

横向对比外部相近技术路线的取舍关系 [1, 2]，并用相对链接 `../<category>/<slug>.md` 显式串联同知识包内上下游、正交或互斥的关联卡片。

## 参考资料

- [1] 作者名，论文或技术规范标题，会议或期刊年份，第 3.2 节公式 4，[arXiv:2401.00001](https://arxiv.org/abs/2401.00001)。
- [2] 上游开源实现（`src/module.py` 中的 `compute_step`），[org/repo@abc1234 (src/module.py)](https://github.com/org/repo/blob/abc1234/src/module.py)。
