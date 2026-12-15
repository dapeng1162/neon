# Lakebase LTAP 开发指南

基于开源 Neon 演进 LTAP，在保障事务处理的同时支持慢 SQL 加速和独立分析。目标与设计选项见 [LTAP 方案](ltap-plan.md)。

## 多 Agent 研发

对跨模块改造、事务与恢复语义变更、存储格式演进等复杂任务，使用 [`$pg-kernel-dev`](.agents/skills/pg-kernel-dev/SKILL.md)。简单问答和局部低风险修改可直接处理。

- 主会话担任 Orchestrator。仅主会话委派子 Agent，按问题并行调度 `researcher`，由 `verifier` 独立审查设计和验证方案，通过后再由 `pg_worker` 实施，交回 `verifier` 独立验收。
- 在 [docs/features/](docs/features/README.md) 按任务保存研发状态。先读已有记录，再决定下一步。遵守用户指定的停止点，常规阶段切换无需确认。

## 方案选择

- **质量和架构简洁性优先。** 先保证正确性、数据一致性和可恢复性，再比较职责边界、状态复杂度、可测试性和长期维护成本。
- **评估方案时不考虑实现工作量。** 按同一组验收标准比较候选方案，选出最佳设计并说明取舍，再安排实施步骤。
- 性能优化优先级较低，但**每项关键性能指标相对基线的退化不得超过 20%**。任务有更严标准时从严执行。

## 按需导航

Neon 将 PostgreSQL 计算与存储分离。计算节点把 WAL 发给 [Safekeeper](safekeeper/) 集群持久化。[Pageserver](pageserver/) 消费 WAL，按指定的 LSN 向计算节点提供数据页。

| 要做的事 | 入口 |
| --- | --- |
| 搭建环境、定位代码 | [项目与本地环境](README.md) · [源码布局](docs/sourcetree.md) · [贡献指南](CONTRIBUTING.md) |
| 理解架构与术语 | [开发文档](docs/SUMMARY.md) · [术语表](docs/glossary.md) · [架构提案](docs/rfcs/README.md) |
| 修改 Rust 服务或共享库 | [工作区与依赖](Cargo.toml) · [共享库](libs/) · [构建目标](Makefile) · [CI](.github/workflows/build_and_test.yml) |
| 修改 PostgreSQL 内核或 C 扩展 | [PG 构建规则](postgres.mk) · [扩展](pgxn/) · [PG17 补丁与 CSNLOG](pg_patches/v17/README.md) · [CSNLOG 验收记录](csnlog-task.md) |

## 测试与验收

按变更范围和风险选择检查，遵循贡献指南与模块文档。

- 行为变更要覆盖正常、边界和异常路径。修复缺陷时，用回归测试复现原问题并验证修复。
- 涉及跨模块交互、并发或持久化时，验证对应的集成、隔离或崩溃恢复场景。
- 不得为通过测试而弱化断言、放宽阈值或跳过失败用例。跳过和中断的用例不计为通过。

| 变更范围 | 在仓库根目录执行的检查 |
| --- | --- |
| Rust | 运行 `cargo fmt --all -- --check`、`./run_clippy.sh` 和受影响包的[单元测试](README.md#rust-unit-tests)，如 `cargo nextest run -p pageserver` |
| PostgreSQL 内核与扩展 | 内核变更按版本运行核心回归，如 `make postgres-check-v17`。扩展变更运行相关的 [Neon SQL 回归](test_runner/regress/test_pg_regress.py)或集成测试 |
| PG17 CSNLOG | 与标准版分开构建，使用独立数据目录。按[专用版说明](pg_patches/v17/README.md)运行 `poetry run bash scripts/check_csn.sh` |
| Python | 执行 [Ruff 和 mypy 检查](docs/sourcetree.md#obligatory-checks)，运行相关测试 |
| Neon 集成 | 按[运行指南](test_runner/README.md)启用 `testing` 构建，用 `./scripts/pytest` 指定相关文件或用例 |
| 仅文档 | 核对链接、命令和描述与仓库一致，运行 `git diff --check` |

### 性能对照

可能影响性能时，先确定验收场景、关键指标和统计口径。以任务指定版本为基线，未指定时用变更前版本。在相同环境、构建配置和负载下，对两个版本交替进行多轮[基准测试](test_runner/performance/README.md)，避免并行干扰。

- 按场景逐项报告基线值、变更后数值、变化百分比及异常波动。吞吐量看降幅，延迟看增幅，均以基线值为分母。超限时验收不通过，须修正并复测。证据不足时标明未验证。
- 即使性能退化未超限，也要尽量用性能分析或对照实验解释原因。区分实测结论与推测，说明设计收益和可选优化，供开发者取舍。

## Git 提交

标题简述变更目的。每个 commit 的正文必须包含以下四节，不适用的部分写明原因。

| 必填章节 | 内容 |
| --- | --- |
| Task（任务） | 要解决的问题、影响范围和验收标准 |
| HLD（概要设计） | 总体方案、模块职责、数据流及关键取舍 |
| LLD（详细设计） | 关键实现、接口或数据结构的变化、边界与错误处理 |
| Test（测试） | 实际执行的命令和结果，未运行的检查及原因，涉及性能时附对照数据和退化分析 |

涉及兼容性、迁移或回退时，补充风险和处理方案。

## 交付

- 逐项对照验收标准报告实测结果、未验证项及原因、遗留风险和阻塞。分别说明自检结果和独立审查结论，未做独立审查时明确注明。
- 跨阶段任务在已有项目记录或交付摘要中保留已完成项、关键决策、验证证据、阻塞和下一步。
