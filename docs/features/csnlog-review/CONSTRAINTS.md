# 约束

| ID | 类型与状态 | 依据与范围 |
| --- | --- | --- |
| U1 | USER LOCKED | 只解决 PG17 问题，性能问题暂缓。低危项可不修，复杂度高的方案交用户权衡。 |
| D1 | DERIVED VERIFIED | R1 记录头与元组头各扣一次。R2 不得阻塞旧 AP 首次访问子表，不得释放调用者之前持有的锁。plan_review v1 核对。 |
| AD-1 | ARCHITECTURE ACCEPTED | 在 DELETE 解析处统一偏移和长度，保留通用解析器。 |
| AD-2 | ARCHITECTURE ACCEPTED | 短持子锁，保留父锁和原有两种等待，再锁原对象并重新核对。 |
| AD-3 | ARCHITECTURE SUPERSEDED | 用户收窄至 PG17 后不改跨版本的续租逻辑。 |

若 WAL 布局、DDL 身份保护或协议契约需要变化，重新审查相关决策。
