# 源码与依赖核对

基线 ltap 720a7c0c，PG17.5 1e01fce，pg_patches/v17/series.csn 0001–0023。本地 openEuler aarch64，ECS Ubuntu x86_64 单独工作树。两名 researcher 只读，以下为源码结论，测试另记。

| ID | 来源 | 路径与事实 | 反例与验证 |
| --- | --- | --- | --- |
| R1 | source_research | 0001、0006 和 0013–0016，生成树 src/backend/utils/adt/xid8funcs.c 的 pg_snapshot_csn 仅对 AP 返回当前快照的 csnSafe。access/transam/xlog.c CsnPublishDurable 由 WAL writer 取本地刷盘与外部确认的较小者，公告本身也要确认。pgxn/neon/walproposer_pg.c 提供多数派钩子。 | pg_safe_csn、快照和持久公告有别。异步提交崩溃可能丢失。见 test_runner/regress/test_csnlog.py 的持久水位测试。 |
| R2 | source_research | PG17 tcop/pquery.c PlannedStmtRequiresSnapshot、parser/analyze.c、tcop/postgres.c。无参数 LOCK 和 SET 不固定首个查询快照。0016 GetSerializableTransactionSnapshotInt 遇提交空洞返回 40001，AP 不支持 DEFERRABLE。 | 直接 RR 后首次访问遇 TRUNCATE 或重写可能读空，见 PG doc/src/sgml/mvcc.sgml。内部目录缓存也不同于显式目录查询。pg_patches/v17/tests/csn_visibility.py 可制造 SyncRep 空洞。 |
| R3 | source_research | pgxn/neon/libpagestore.c 定义 neon.tenant_id、neon.timeline_id。计算节点 SQL 事务有自身保留保护。控制器 csn_snapshot 租约用于跨分片直接读历史页。 | 两条时间线可有相同 LSN。不能只用组名做源身份。 |
| R4 | catalog_research | 当前仓库没有 Iceberg Catalog。proxy 的 parquet 用于日志。test_runner/fixtures/remote_storage.py 提供 Moto。实查 PyIceberg 0.12.0 wheel 的 TableMetadataV3.model_dump_json 拒绝写 V3。[PyIceberg 源码](https://py.iceberg.apache.org/reference/pyiceberg/table/metadata/) | 仅提高 JSON 版本号缺少 V3 行谱系，普通 Parquet 读取也无法应用 DV。 |
| R5 | catalog_research、主会话 | [Apache Iceberg 1.10.1 源包](https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-core/1.10.1/) 的 BaseMetastoreTableOperations 支持私有 metadata 指针；SnapshotProducer 维护 V3 行 ID。GenericAppenderFactory、IcebergGenerics.project、BaseDeleteLoader、BaseDVFileWriter 与 RowDelta 对应 Parquet、位置读取、DV 合并与替换。[V3 规范](https://iceberg.apache.org/spec/) | 初始字段 ID 可能重排，应以 table.schema 为准。每文件最多一个 DV，重写必须包含先前删除。REST 只提供固定切点，防止跨两次 load 跳版。 |
| R6 | 主会话 | ECS /opt/neon 为较早的 0022 树。独立副本覆盖 git archive 720a7c0c，沿用原始 PG 源码与其它版本头文件，专用构建单独安装。JDK、Maven、服务数据均置于测试目录。 | 仅使用旧二进制不足以验收当前切点。 |

原始参考方案针对另一 PG 版本。对本任务，CSN 是实际提交记录结束 LSN。PG17 上优先复用执行器的一致性、TOAST、回滚与 DDL 行为。无修改块位图时从存储层重建行会引入额外可见性和物理格式契约。增量取数接口以后可替换，发布契约不依赖来源的存储布局。
