---
name: pg-kernel-dev
description: 组织 PostgreSQL、Neon 与 LTAP 的跨组件研发，适用于事务、并发、恢复、存储格式及协议变更的规划、实施、独立验收和跨会话接续。简单问答与低风险局部修改可直接处理。
---

# 数据库研发编排

主会话负责需求、技术决策、集成与交付。遵守[仓库规范](../../../AGENTS.md)和目标目录的局部约定。先读本次指令，再核对工作树和已有记录。用户指定的范围与停止点优先。

## 选择操作

这些操作是对话约定。只讨论、评估或要求只读计划时，直接给出分析，不创建记录。明确要求设计落档时用 `init`，明确要求实现时用 `run`。仅提供目标或提到技能不表示授权改代码。

| 操作 | 行为与停止点 |
| --- | --- |
| `init` | 调研、拟定 RFC 或简要设计、拆分任务、建立验证矩阵并独立审查。仅写设计与研发记录，报告审查结论后停止 |
| `run` | 新任务先规划，已有任务先恢复。方案通过后在授权范围内实施、复验、集成并完成独立终审 |
| `resume` | 按[恢复规则](references/state.md)核实当前版本、有效证据和授权。已到停止点则报告状态，不能从 `init` 自动进入实施 |
| `replan` | 用新证据修订受影响的计划或设计，按需复审。仅按原有授权继续 |
| `verify` | 直接独立检查现有实现。仅更新适用的验收和状态记录，报告缺口后停止，不自动修复。用户要求只读时仅在回答中报告 |

例如 `$pg-kernel-dev init snapshot-retention` 先审方案，`$pg-kernel-dev run snapshot-retention` 开始实施。单独验收可用 `$pg-kernel-dev verify snapshot-retention`。外部资源、提交、推送等操作各自核实授权。

## 找到记录

沿用用户指定的任务或已确认的项目记录。持久化的新任务在 `docs/features/<短名>/` 使用 [PLAN.md](assets/PLAN.md) 和 [VERIFICATION.md](assets/VERIFICATION.md)。由主会话维护当前状态与证据索引，按需链接正式设计。原始日志和环境流水保存在测试产物中。

新建时从仓库根目录执行，替换示例短名为单个英文目录名。创建失败时检查已有记录，不覆盖。已有目录仅补缺失的必要文件。

```sh
task=snapshot-retention
mkdir -p docs/features &&
  mkdir "docs/features/$task" &&
  cp .agents/skills/pg-kernel-dev/assets/PLAN.md .agents/skills/pg-kernel-dev/assets/VERIFICATION.md "docs/features/$task/"
```

## 规划与评审

1. 按[规划规则](references/planning.md)提炼原始目标、范围、来源和验收条件。拆分独立问题并行委派 `researcher`。涉及 PG 时按[内核与扩展](references/postgres.md)核对实际构建。
2. 按[文档规则](references/documentation.md)选择设计载体，比较方案，说明不变量、失败路径和回退边界。按可独立验收的行为拆分任务，预定每个提交的实现、测试、文档和 CI 范围。
3. 编码前按[测试与 CI](references/testing.md)建立验证矩阵。涉及性能时先按[性能对照](references/performance.md)锁定基线、指标和方法。
4. 将原始要求、基线、候选方案、任务依赖与矩阵交未参与设计的 `verifier` [独立审查](references/verification.md)。处理反例并复审。未通过不得实施。遵守当前操作的停止点。

## 实施与交付

1. 只派发就绪任务。向 `pg_worker` 给出设计版本、文件范围、依赖、不变量、验证 ID 和重评条件。并行任务分开写入范围及测试环境，性能对照串行执行。
2. 核对完整差异和自测结果，交 `verifier` 复核。遇到失败、需求变化或基线变化，按[影响分析](references/state.md)修复、重排或复审，继续不受影响的已授权工作。
3. 从原始基线对全部增量做独立终审，按[交付检查](references/delivery.md)报告各项结论。无提交授权则保留工作树。

仅主会话委派。角色定义见[项目配置](../../../.codex/agents/)。角色不可用时向独立的通用子 Agent 提供相应职责。确实无法委派时继续允许的调研和自检，标明独立审查阻塞，不能以自检替代。
