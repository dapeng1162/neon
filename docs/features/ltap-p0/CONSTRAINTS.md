# 当前约束与决策

| ID | 类型 | 状态 | 内容及证据 |
| --- | --- | --- | --- |
| C1 | USER | LOCKED | 目标为形态 1 + 3 基础版，使用 PG17、已有 CSNLOG，稳定性与架构优先。[原文](GOAL.md) |
| C2 | DERIVED | VERIFIED | AP 查询切点与公告分别确认，处理 DDL 首次访问及空洞。R1–R3。 |
| C3 | DERIVED | VERIFIED | 使用真实 V3 行谱系、按数据文件合并 DV，整组提交后才可见。R4–R5。 |
| AD1 | ARCHITECTURE | ACCEPTED | 独立 PG17 写者 SQL 安全快照，先锁后读，全组有界取数，成功结束源事务再等公告。 |
| AD2 | ARCHITECTURE | ACCEPTED | Java 17 独立模块使用 Apache Iceberg、行多重集差分、真实 DV，按目录投影同步 DDL。 |
| AD3 | ARCHITECTURE | ACCEPTED | 不可变对象、单机 SQLite 原子指针、按切点寻址的只读 REST，历史只保留。 |

取舍、重评条件与状态变更见 [DECISIONS](DECISIONS.md)。
