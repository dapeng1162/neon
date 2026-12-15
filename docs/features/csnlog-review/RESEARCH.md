# 源码复核

比较 main 5165b524 与 ltap 11dba109 的干净基线。PG17.5 为 1e01fcea，series.csn 0001–0022 的重放源码已核对补丁和树摘要。下列实验来自规划阶段主会话在 ARM64 上的独立临时专用集群，使用与补丁栈 backend 和 include 相同的本地断言构建。

- R1 主会话核对 heapam.c 的 DELETE 组装和 neon_rmgr_decode.c 两版逻辑。旧代码已从 DELETE 头之后读取，却扣了两次元组头长度。编译断言确认 PG17 标准和专用头分别为 12、16 字节，元组头为 9 字节。
- R2 wal_ddl 追踪 tablecmds.c、indexcmds.c 与 pg_inherits.c。取消并发分离后，旧 RR 读者已持有子表共享锁，FINALIZE 再持共享锁等旧 VXID，读者对 ONLY 子表要求排他锁。实测 FINALIZE 返回 40P01。普通并发分离第二阶段在重新取得表锁前就已等待。
- R3 主会话核对 compute_tools 的 lsn_lease_bg_task、collect_leases 和 configure。明确拒绝优先于瞬时失败。请求结束时配置未变会退出唯一的线程，随后配置通知无法恢复。普通 LSN 租约和精确 CSN 期限有刻意的隔离测试，当前静态模式只携带 LSN。
- R4 wal_ddl 与主会话核对 C1、M4、M6。实测空 origin 事务未分配 XID 且无 COMMIT，正常写入和头 XID 为零的 COMMIT PREPARED 均对应正确结束位置。0005 已合并 apply 锁的完整 XID。ExportSnapshot 先复制并丢弃 AP 例外，ImportSnapshot 先清零。
- R5 主会话核对 M1。重复的键和 LSN 在内存层会覆盖并告警，但 AtSubCommit_childXids 保证顺序。实测 1050 个子事务跨 CSNLOG 页严格递增。
- R6 bench、wal_ddl 与主会话核对性能证据。C、D 都使用 legacy，预留锁竞争增加不能直接归因于 TP 的 CsnLookup。M2 是基址前后余量取舍，M3 越界行锁可能增加 MultiXact 消耗，M7 初始化须先于发号。M5 空闲 11 秒后一次同步提交公告等了 3.657 秒，随后一次 0.417 秒，远端确认未测。历史实验见 [CSNLOG 记录](../../../csnlog-task.md)。

## 风险和处理

| 复核项 | 判断 | 处理依据 |
| --- | --- | --- |
| H1 | 确认，高风险 | 旧元组越过记录尾部，PG17 标准版多取 3 字节，专用版多取 7 字节。正常输出不一定暴露长度偏差。局部修复，不改 WAL。 |
| H5 | 确认，中风险 | 需要取消并发分离、旧快照与子表排他请求相遇，影响是可重试的事务失败。仅调整 FINALIZE 的本次子表锁，补上身份复核。 |
| C1、M1 | 所述生产路径未证实 | 空 origin 事务和非单调子事务列表的前提不成立。保留现有重放校验。 |
| M4、M6 | 在最终补丁栈已处理 | 以完整重放后的源码为准。 |
| H2、H3 | 当前契约下不构成缺陷 | 精确 CSN 保活和静态 LSN 续租用途不同。扩展接口需要确定调用方、权限与 GC 保证，超出本次范围。 |
| H4 | 拒绝后退出可达，时钟偏差取决于部署 | 共享线程覆盖多个版本，按 PG17 限定排除。相对 TTL 涉及跨服务变更。 |
| H6、M2、M3、M5、M7 | 暂缓 | 存在延迟或资源消耗的可能，现有数据不足以将吞吐变化归到报告中的具体机制。 |
