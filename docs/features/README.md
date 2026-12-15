# Neon 与 LTAP 研发任务

在仓库内用 `$pg-kernel-dev` 发起任务。提供目标即可，已有思路、固定要求和验收标准可以分别补充。以下操作是 [Skill](../../.agents/skills/pg-kernel-dev/SKILL.md) 的提示词约定，直接在 Codex 对话中使用。

```text
$pg-kernel-dev init buffer-replacement
目标是降低高并发下的页面替换竞争。可以考虑分区管理共享状态。
必须保持磁盘格式和默认策略兼容。用并发回归和同机性能对照验收。
```

| 操作 | 何时使用 | 停止点 |
| --- | --- | --- |
| `init` | 先看方案 | 完成调研、设计、计划、验证矩阵和独立方案审查，不改产品源码和测试 |
| `run` | 从目标开始或执行已有方案 | 规划通过后自动实施、处理失败并完成最终独立验收 |
| `resume` | 跨会话接续 | 核对工作树和证据后继续上次授权的范围 |
| `replan` | 新事实影响原方案 | 评估影响、修订、复审，按原授权继续 |
| `verify` | 独立检查当前实现 | 复验并记录结论、缺口和受影响项，不修复实现 |

```text
$pg-kernel-dev run buffer-replacement 锁定 AD-001，其他决策允许按证据修订。
$pg-kernel-dev resume docs/features/buffer-replacement/
$pg-kernel-dev replan buffer-replacement 发现检查点路径也会访问共享状态，请评估影响。
$pg-kernel-dev verify buffer-replacement
```

上述名称和决策编号仅作示例。显式调用 `$pg-kernel-dev` 并提供研发目标时，默认执行 `run`。仅需预览方案时用 `init`，后续用 `run` 授权实施。只有用户明确锁定的选择才进入 `LOCKED`。

## 在哪里看进展

每个项目在本目录下使用一个稳定的短目录名。[_template](_template/) 是新任务的起点，已有项目沿用原目录。主会话统一写入，调研和验收结论保留提供者与证据来源。

| 文件 | 先看什么 | 谁决定内容 |
| --- | --- | --- |
| [GOAL.md](_template/GOAL.md) | 原始要求、非目标、验收标准 | 用户确定，主会话整理 |
| [RESEARCH.md](_template/RESEARCH.md) | 基线、调用路径、不变量与未知项 | Researcher 提供事实 |
| [CONSTRAINTS.md](_template/CONSTRAINTS.md) | 用户约束、源码约束和当前技术选择 | 按来源与状态区分权限 |
| [DESIGN.md](_template/DESIGN.md) | 当前有效的 HLD 和 LLD | 主会话设计，Verifier 审查 |
| [PLAN.md](_template/PLAN.md) | 当前阶段、依赖、任务状态、下一步 | 主会话调度 |
| [VERIFICATION.md](_template/VERIFICATION.md) | 编码前的验证矩阵、历次证据与最终结论 | Verifier 独立判定，实施者自测单列 |
| [DECISIONS.md](_template/DECISIONS.md) | 决策来源、修订原因和失效范围 | 主会话按时间追加 |

恢复时先看 PLAN 与 GOAL，再按依赖读取约束、设计和验证记录。只有需要追溯时才展开研究和决策历史。已有的 [LTAP 方案](../../ltap-plan.md)与 [CSNLOG 历史](../../csnlog-task.md)可以直接引用，核对适用版本后再采用。
