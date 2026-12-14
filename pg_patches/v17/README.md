# PG 17.5 专用格式实验

仓库保留 `vendor/postgres-v17` 的 gitlink。默认 `series` 构建继续使用原有 Neon 格式。
`series.csn` 独立列出实验补丁，必须从全新集群开始，不能混用数据目录、扩展或工具。
当前仅可用于独立 PostgreSQL 验证，尚不能接入 Neon Pageserver 或 Safekeeper。

## 构建与验证

在 Neon 根目录执行。需要仓库已有的 PostgreSQL 构建依赖、Python 3 和 Git。
`PG_V17_SOURCE` 可以指定与固定提交一致的干净源码归档解包目录。
构建输出可用命令行参数 `BUILD_DIR` 和 `POSTGRES_INSTALL_DIR` 重定向。

```sh
python3 -m unittest -v scripts.test_prepare_postgres
make PG_V17_SERIES=series.csn postgres-check-patches-v17
make -j8 postgres-check-csn-unit-v17
make -j8 postgres-check-csn-v17
```

单元目标安装到 `pg_install/csn/v17`，包含重编的 `neon_rmgr`。Linux 还使用 GNU ld
连接实际后端对象执行 SQL XID 函数测试。完整目标须以非 root 用户运行并安装
`psycopg2`，会在临时目录新建集群，执行并发与重启、堆页 WAL、逻辑复制、
PG 核心回归及隔离测试。手工启动时在首次写入之前设置
`shared_preload_libraries = 'neon_rmgr'`，否则该 fork 的自定义堆 WAL 无法恢复。

## 可见性与持久性

```sql
SELECT pg_safe_csn(), pg_csn_hole_seconds();
SELECT pg_xact_csn(pg_current_xact_id_if_assigned());
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL csn_read_safe = on;
SELECT pg_snapshot_csn();
COMMIT;
```

- `pg_xact_csn(xid8)` 查询已完成且仍保留的提交。未提交、已回滚和历史已截断的事务返回 NULL。
- `pg_safe_csn()` 读取此实例已经发布的连续提交前缀，采用 COMMIT 或 COMMIT PREPARED 的 WAL 结束位置。
  `pg_csn_hole_seconds()` 是最早未退休提交从预留开始的秒数。没有空洞时为零。
- 在只读事务的第一次查询前设置 `csn_read_safe`。堆 MVCC 使用快照中固定的标量。
  `pg_snapshot_csn()` 返回当前 AP 快照的水位，普通快照返回 NULL。
  AP 拒绝 SERIALIZABLE、导入和导出 XID 列表。普通事务在空洞区间沿用 PG 快照里的在途事务信息。
- 本地发布与 WAL 持久化有独立语义。异步提交在崩溃时可能丢失。
  下游发布还必须检查持久化与所有分片的可读位置，不能单独使用本地水位作为跨节点承诺。

## 当前边界与回退

SQL `xid` 为无符号 64 位，专用逻辑复制协议为 `170501`，两端都要升级。
后端分配器和多数 WAL 字段仍是 PG17 的 32 位 TransactionId。
转换本地近期 XID 依赖 PG 的半周期有效窗口。极旧冻结行无法恢复原始 epoch。
页基址与重设 WAL 已有隔离测试，尚未接入普通表读写、冻结、索引和 Neon 自定义堆重放。
请勿将协议和 SQL 边界测试解读为原生 64 位事务已经可用。

停用实验实例后使用 `make postgres-baseline-v17` 的独立原版安装或默认 Neon 构建，
只连接与其匹配的集群。此实验不支持原地升级、降级或已有数据迁移。
