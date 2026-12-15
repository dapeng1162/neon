# PG17 LTAP P0 工作计划

2026-12-15，用户在本会话调用 pg-kernel-dev，要求设计实现形态 1 + 形态 3 基础版。操作 run，授权调研、设计、审查、实现、自测及独立验收，最初停止于工作树交付。起点为干净的 ltap 分支 720a7c0c49cc44d4f8f0a92de85ed00da658d0a2，PG17 gitlink 1e01fce，series.csn。已有 csnlog-review 任务已完成，保持原样。设计 v1 与 T1–T4 已通过独立验收。验收后用户要求「commit」，授权将本次代码、测试和文档一并提交到本地，不推送。

## 实施划分

| 任务 | 依赖与状态 | 负责人及边界 | 通过条件 |
| --- | --- | --- | --- |
| T1 | v1 审查，DONE | pg_worker，ltap 内 Model、PG Source、Catalog、REST、入口和对应单测。C1/2，AD1/3 | AC1/2/4/5/6，V1–3、6–7 |
| T2 | v1 审查，DONE | pg_worker，ltap/pom.xml、Warehouse 与 Iceberg 辅助类及其单测。C3，AD2 | AC3/4/6，V4–5 |
| T3 | T1/T2 接口，DONE | pg_worker，ltap 集成驱动、AP 读回验证，主会话调度 ECS、性能及文档。 | AC1–7，V1–9 |
| T4 | T1–3，DONE | verifier 最终检查全部实现、证据和剩余风险 | AC1–7，V10 |

T1、T2 依照预定接口并行。若受库语义、可见性、锁序、格式、原子性或性能约束影响，暂停关联项复审。不改 Neon 内核和默认依赖。

2026-12-15 source_research、catalog_research 交回只读结果，已汇总 R1–R6。ECS 独立准备专用基线成功。设计 v1、矩阵交独立审查，尚未开始产品编码。

2026-12-15 review 通过 V0。T1 交 source_worker，T2 交 iceberg_worker，状态 PLANNED → READY → IN_PROGRESS。执行 v1，边界见设计末节。主会话准备基线 CSN 全套检查与 T3 环境。

T1/T2 接口已落实，T3 进入 IN_PROGRESS。iceberg_worker 负责仓库内可复验的 PG 端到端驱动和独立 AP 读回，主会话负责额外 Neon 实例交错、S3、运行说明、基准、验收材料。T2 自检第一轮 4 项通过，未独立验收。

T2 和 T3 实现交回，T2 进入 VERIFYING。T1 的分组、身份、水位、SQL 源交回，REST 子 namespace 处理仍在自查。T3 的 ECS 集成与单项轻量性能验证仍在进行。review 先复核已交接实现，T4 待完整差异和证据。
T1 最终交回，REST 嵌套 namespace 修正完成，进入 VERIFYING。

用户询问性能验证复杂度，保持一个 TP 轻量对照，无新负载矩阵。主会话已核对 T1/T2 全部代码和自测记录。运行手册见 [ltap/README.md](../../../ltap/README.md)。

T1、T2 独立复验核心通过。T3 V7 发现 ApRead 示例打印内部位置，交 iceberg_worker 局部修复并回归。仅影响示例展示，存储和差分按业务列宽度读取，TP 对照未调用示例，V1–6 与 V9 不失效。

T3 修复、ECS 集成和性能交回，T3/T4 进入 VERIFYING。E5 反例已纳入实际回归，E8/E9 证明修复有效。由 review 以 720a7c0c 和源码摘要 b3ecec10f2bd 复核完整工作树、CLI、故障、性能和测试证据。

2026-12-15 review 完成最终复验与证据核对，T1–T4 全部 DONE，无阻塞。保留边界见 [验收记录](VERIFICATION.md)。ECS 进程均已停止，已清理本次临时数据目录和 Rust 构建缓存，专用测试目录保留日志与测试材料。后续若扩大规模或部署范围，分别重新评估源端增量、Catalog 高可用和引用回收，未自动启动下一阶段。
