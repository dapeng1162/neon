# 设计 v1.1

适用 ltap 11dba109，v1 由 plan_review 独立通过。v1.1 仅缩小范围，不改变 PG17 的设计。各项独立发布和回退，无磁盘、WAL、SQL、网络协议或快照格式迁移。

## AD-1 逻辑解码

PG17 标准版和专用版的 DecodeNeonDelete 在按记录头定位旧元组时扣除相同的 DELETE 头长度，减法前验证长度。DecodeXLogTuple 继续处理元组头。入队前用实际解码长度回算记录长，捕获 SQL 输出难以发现的偏差。见 V1。

## AD-2 FINALIZE

保留父表 ShareUpdateExclusiveLock。子表只在读取原 OID 和 pending marker 时持有本次 AccessShareLock，等待原 CSN 边界和旧 VXID 前将本次引用关闭并解锁。按原 OID 重开并取得 AccessExclusiveLock，验证名称仍解析到原 OID，沿用原有父子关系和 pending 校验。允许 marker 被冻结，冲突即报错，绝不操作同名替换对象。见 V2。
