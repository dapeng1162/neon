# PG17 LTAP P0 设计 v1

基线 720a7c0c。C1–C3，AD1–AD3。review 独立审查通过，见 V0。

## HLD

只增加独立 Maven 模块 `ltap/`，Java 17，Apache Iceberg 1.10.1、PostgreSQL JDBC、SQLite JDBC、Jackson。默认构建与运行完全不加载。源端仅连单写 PG17 CSN Compute。一次取一个用户 schema 里的持久普通堆表集合。Publisher 在源事务内有界提取行并提交，只在持久公告到达后处理 Iceberg 差异，最后写入独立 Catalog 数据库。常驻进程按间隔串行执行，也可单次触发。AP 连接独立只读 HTTP 进程，以 group 查一次不可变全局切点，再用标准 REST Catalog 加 S3 或本地 file URI 读取。无 PG 写回、无槽、无 PageServer 租约或共享 GC。

## LLD

### 提取和水位（T1，V1–V3）

- 独立会话拒绝 PG17 外版本、普通版、恢复节点和非 UTF8。固定 search_path，锁和查询超时，JDBC 使用直接会话、禁止连接池换后端。绑定 tenant/timeline（独立测试 PG 取 system_identifier）、库名与 OID、源 schema 名和仓库地址至 group。禁止同组切源，分支和时间线重置用新组。PG LSN 用无符号 64 位或固定 16 位十六进制无损表示，禁止浮点与字符串字典序比较可变长 LSN。
- 预发现目标对象名与 OID，拒绝分区、继承、外表、非持久表、非 heap、RLS、非法标识或不支持的类型，忽略视图、索引等非源对象。限制用户 schema，SQL 标识符引用，HTTP 标识符用安全子集。启动 SERIALIZABLE READ ONLY NOT DEFERRABLE，SET LOCAL csn_read_safe=on、row_security=off、短 lock_timeout，**首次查询前**按确定顺序 LOCK TABLE ONLY ... IN ACCESS SHARE MODE NOWAIT，避免 TRUNCATE 或重写跨初次访问。pg_snapshot_csn() 非空且非零。重新查询完整对象集合比对预发现，核实实际锁与 OID 及读取列来自目标物理关系，拒绝竞态。空洞引发 40001 时整批重试。用户读取契约为 SI。
- 直接 SELECT 显式列 FROM ONLY，JDBC 分批读，至少支持 int2/int4、int8、bool、text/varchar/bpchar、bytea，映射 integer、long、boolean、string、binary，NULL 保留。按 PG 内置类型 OID 检查，避免同名类型、保留元数据列冲突。行、累计字节含列开销设置小表组上限，超限整批拒绝。COMMIT 成功后同一连接有界等 pg_published_csn() >= cut，超时、断连、序列化或取数失败不进入发布。释放锁和 xmin 后才访问对象存储。
- 接口约定在包 `io.neon.ltap`，T1 提供 Model.java，嵌套 records：Column(int attnum,String name,int oid,int typmod)、Relation(long oid,List<Column> columns)、Image(Relation relation,List<List<Object>> rows)、Pointer(Relation relation,long snapshotId,String metadataLocation)、Batch(String source,String csn,Map<String,Image> tables)。csn 为 PG 标准 LSN，值为 Integer/Long/Boolean/String/ByteBuffer/null。T2 提供 Warehouse.java，构造 Warehouse(String root)，AutoCloseable，Pointer stage(String name,Image image,Pointer previous,String csn)，previous 可空；REST 获取已提交 metadata JSON 可用 JsonNode metadata(Pointer p)。不在 S3 前缀放凭据，S3 使用 SDK 环境链，兼容端点另配。

### Iceberg（T2，V4–V5）

- 单次操作使用私有 TableOperations，从上个 metadata URI 打开或新建 V3 表，分配唯一目录和文件名，禁用提交后物理删除。只输出 metadata 指针，S3 与本地路径共用逻辑。首次和空表也需合法快照，summary 带 safe_csn、safe_commit_lsn。表消失即在新映射中移除。重建、更改类型和不兼容列变化用新表 UUID 全量建代，旧快照完整保留。相同 OID 且旧列签名完全一致的尾部加列用 updateSchema 添加可空列，保留旧 ID，更新时按新 schema 对照。按 attnum 防止同名复用。新表实际按 table.schema() 写。
- 以源行的完整类型化值计数，二进制按内容、NULL 等值，保留重复次数。上一版按 IcebergGenerics 投影用户列和 _file、_pos，应用既有 DV 后逐行抵消，未抵消的旧位置用 BaseDVFileWriter 写 Puffin。按文件关联旧 delete files，经 BaseDeleteLoader 读出并合并，RowDelta 移除被替换的 DV，同一数据文件最多一个有效 DV。剩余源行追加 Parquet。更新等价于删旧增新。无变化可沿用指针（summary 表示最后写入切点）。同切点重试不得重复行。任何失败均不改变已发布元数据。P0 不执行物理删除或快照过期。
- 资源成本为源行数和上次可见行的扫描，源批次内存受限。元数据、死行和失败对象保留，长期需要单独的压缩与引用回收方案。超大型单值仍受 JDBC/JVM 限制，部署需设内存上限。

### 原子发布与 REST（T1，V6–V7）

- SQLite 本地可靠文件系统。global_snapshots 按 group 和无损 csn 唯一，含源身份、发布时间（不冒充提交时刻）、完整表名到 Pointer 的映射。先读上版，暂存所有表后短写事务串行校验最新仍等于期望值，校验来源和单调性，插入整组并持久提交。相同源相同切点幂等，较旧或基线被替换时拒绝并由下一轮重取。多进程竞争不得覆盖已提交对象。发布前崩溃只留孤儿，提交后应答丢失可重读。无变空组也能发布。
- 仅监听本机的只读服务，独立于源会话。自定义全局快照查询返回固定 namespace、CSN 和快照映射。标准 /v1/config、namespace 与 table 列举及 load 返回标准 metadata-location 和 metadata；按不可变 namespace 解析历史，不在多次 load 间重取 latest。只读，缺失/非法路径报错。禁用写端点，不对外传 DSN 或凭据。AP 依赖 Catalog 和相应只读对象权限。运维需限制 S3 列举和写权限，未发布是指未通过 Catalog 可见。
- V8–V10 覆盖默认隔离、端到端、性能和回退。只需停 Publisher 和 REST 即可回退，保留元数据库与全部历史对象以重启。禁止复用到不同时间线或更改仓库身份。

### V0 核实的边界

对空表也要核实读取来源 OID，不能依赖返回行中的 tableoid。schema 可以在表锁外被改名重用。尾部加列即使空表或全为 NULL 也要新增绑定新 schema-id 的快照。相同 CSN 仍先校验数据源。共享一个 Puffin 的多个数据文件只更新其一后，其余 DV 仍须有效。
