# Neon PG17.5 的 64 位 XID 与 CSNLOG

这是用于单写多读的新集群格式。仓库保留 `vendor/postgres-v17` 的 gitlink，
[series](series) 继续构建标准版，[series.csn](series.csn) 独立列出专用版的全部补丁。
两者分别构建、初始化和运行。不要混用数据目录、时间线、扩展、逻辑复制端和工具。
开发过程和分阶段验证见 [任务历史](../../csnlog-task.md)。

## 从固定源码构建

在 Neon 根目录执行。需要项目构建依赖、四个固定的 PG 源码目录、Git 和 Python 3。
`PG_V17_SOURCE` 可以指向与固定提交一致的干净源码归档解包目录。
准备脚本核对基线和补丁，生成源码树，不在子模块工作树内打补丁。

```sh
python3 -B -m unittest -v scripts.test_prepare_postgres
make PG_V17_SERIES=series.csn postgres-check-patches-v17
make -j8 neon-csn
make -j8 postgres-check-csn-v17
```

- `make neon-csn` 将 PG 安装到 `pg_install/csn/v17`，将 Rust 绑定、服务和 PGXS
  产物放到 `build/csn`，调试版服务在 `build/csn/target/debug`。发布构建使用
  `make -j8 BUILD_TYPE=release neon-csn`。服务和 PG 使用同一套头文件。
  该目标会忽略普通安装的 `PG_INSTALL_CACHED` 设置。
  0021 在共享内存的 `PGPROC` 中增加了快照导出者信息，升级测试构建时需要重新编译
  服务端扩展，并重启所有使用该构建的 PostgreSQL 进程。
- 仅做 PG 验证可用 `make -j8 postgres-check-csn-unit-v17` 及
  `make -j8 postgres-check-csn-v17`。后者需要普通用户和 psycopg2。Linux 上用 GNU ld
  链接实际后端，检查 SQL XID 函数、提交暂停与崩溃、页基址 WAL、复制、核心及隔离回归。
  独立运行 PG 时首次写入前须设置 `shared_preload_libraries = 'neon_rmgr'`，以支持自定义堆 WAL 重放。
- 在 Linux 上完成上述后端构建后，可单独运行
  `python3 pg_patches/v17/tests/csn_stress.py pg_install/csn/v17/bin build/csn/v17/src/backend/test-csn-postgres`。
  该测试在一次提交发布前暂停 12 秒，保持 99 个独立写会话并发提交，
  检查 TP 和 AP 的旧快照、差分计数、共享内存占用及空洞关闭后的发布进度。
- [专用 CI 脚本](../../scripts/check_csn.sh) 可用 `poetry run bash scripts/check_csn.sh`
  执行，包含上述构建、监控配置生成、Rust 定向测试和 [Neon 集成测试](../../test_runner/regress/test_csnlog.py)。
  使用 debug 构建、testing 功能和 `storage_scrubber`，若专用测试被跳过则失败。
- 存储与计算镜像都传 `--build-arg PG_V17_SERIES=series.csn`，计算端选
  `--build-arg PG_VERSION=v17`。初次验证可额外传 `--build-arg EXTENSIONS=none`
  排除可选第三方扩展。需要按专用头文件重新编译并验证每个所需的第三方扩展。
  默认镜像参数仍然选择标准格式。单独生成监控配置可运行
  `make -C compute PG_VERSION=v17 PG_V17_SERIES=series.csn neon_collector.yml`。

## 存储和可见性

后端 TransactionId 和 SQL `xid` 使用无符号 64 位。堆元组使用 32 位短 XID 和页内
64 位基址，访问元组时结合页面上下文解释。基址移动保留已存在行的完整事务号，
受页面锁和 WAL 保护。页面跨度耗尽时可安全冻结或换页，无法安全表示时拒绝操作。
专用逻辑复制协议版本为 `170501`。物理控制文件版本为 `17052`。
远程时间线索引从 v16 开始记录 `pg17_xid64`，挂载时拒绝不匹配的格式。
旧索引缺少标记时只按标准格式处理。

同一事务树的已提交成员在 `pg_csnlog` 中各占 8 字节，值为 COMMIT 或 COMMIT PREPARED
的 WAL 结束 LSN。子事务回滚不写提交值。CLOG 判断事务状态。提交保留并行 WAL 插入和
Group Commit，后来的事务可越过尚未发布的提交完成。本地安全前缀止于首个空洞之前，
恢复时重放提交记录补齐 CSNLOG。异步提交在崩溃时仍可能丢失。

```sql
SELECT pg_safe_csn(), pg_published_csn(), pg_csn_hole_seconds();
SELECT * FROM pg_catalog.pg_csn_stats();
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL csn_read_safe = on;
SELECT pg_snapshot_csn();
COMMIT;
```

- **TP** 默认 `csn_visibility=csn`。快照固定已提交水位与尚未完成的例外集合，
  保留读己之写、命令号、子事务和回滚语义。`verify` 对需要判定的版本同时检查原生 MVCC，
  记录检查次数，发现差异就报错。`legacy` 使用原生 TP 可见性，仍写入专用格式。
- **AP** 在只读事务首次取快照前设置 `csn_read_safe=on`。AP 按固定安全前缀读取，
  不因 TP 模式切换而改变。跨语句复用同一水位使用 REPEATABLE READ。
  AP 水位不能用 `pg_current_snapshot()` 的 XID 列表表示，改用 `pg_snapshot_csn()`。
  此函数对普通快照返回 NULL。SERIALIZABLE 快照跨越提交空洞时返回
  `40001`，应重试整个事务。只读 SERIALIZABLE DEFERRABLE 的安全读取不受支持。
- **快照转交** 使用 PG 的导出和导入接口，两端必须选择相同的 TP 或 AP 语义。
  导入 AP 快照后访问会话临时关系返回 `0A000`。导出者无法保留另一个会话临时表的
  旧行版本。本地 AP 和普通 TP 导入仍可访问自己的临时表。
- **并发 DDL** 并发建索引、重建索引和分离分区会跟踪初次扫描到的旧快照及其后续转交。
  如果另一数据库的长事务固定了 `xmin`，新事务导出和转交的快照不会因此加入等待队列。
  同一 `READ COMMITTED` 事务可能多次导出不同的语句快照。它们共享原始虚拟事务号，
  接手者仍可能延长等待。及时结束导出和导入事务，避免长时间阻塞 DDL。
- **诊断** `pg_xact_csn(xid8)` 返回仍保留的已发布提交。进行中、回滚及已截断历史返回
  NULL，未来事务号会报 `22023`。检查点或 CLOG 截断推进查询下界后，即使原槽仍在
  同一段中，也不再返回该下界之前的提交。历史查询使用所选切点当时的下界。
  `pg_safe_csn()` 给出本机连续前缀，`pg_published_csn()` 给出持久公告，
  `pg_csn_hole_seconds()` 给出最早在途提交的持续秒数。Neon 写者需要 Safekeeper
  多数派确认。用 SQL 查看 16 个诊断字段，特别是精确 XID、LSN 和差异计数。
  [导出器](../../compute/etc/sql_exporter/csn_stats.sql) 浮点样本可能舍入大整数。

## 跨分片安全读取

通过 Storage Controller 的管理接口发起 POST，权限为 `PageServerApi`。
以下路径均相对于 `/v1/tenant/{tenant_id}/timeline/{timeline_id}/`。

| 接口 | 请求体示例 | 语义 |
|---|---|---|
| `csn_snapshot` | `{}` 或 `{"max_lsn":"0/4000000"}` | 在持久公告、所有活动分片可读水位和可选上界之下，返回实际提交的结束位置 |
| `csn_lookup` | `{"csn":"0/3FFFAD0","xids":["3","18014398509514752"]}` | `csn` 换成前一步的实际返回值。每批 1–1024 个十进制 XID 字符串，保持请求顺序，允许重复 |

成功响应包括 `csn`、`published_csn`、`readable_lsn`、`lease.valid_until`。
查询另含 `csns`，没有保留的提交值为 JSON null。每次查询使用指定的精确提交位置，
不会自动移到更早位置。多批读取要检查返回的租约期限，失效后重新确认快照。
只凭本机水位、任意对齐的 WAL 位置或单一分片的响应都无法确定跨分片安全切点。

控制器检查分片集合和挂载代次，在 0 号分片解析提交，所有分片都成功保护该位置后返回
最早的到期时间。开启非零 `lsn_lease_length`。CSN 租约限制 GC 和底层压缩，
不能越过已生效的 GC 下界。请求不合法时检查 HTTP 400，切点冲突时检查 409，
分片未就绪或暂时没有可读交集时稍后重试。

租约使用绝对到期时间。计算节点、控制器和各 Pageserver 需要同步时钟，
并给网络往返及重试留出续租余量。租约表只保存在内存中。重启或迁移后，
Pageserver 按重新挂载时的 `lsn_lease_length` 暂缓 GC，让读者重新申请保护。
若先缩短租期再立即重挂，这个宽限期可能早于旧租约的到期时间结束。
缩短或关闭租期前，先停止发新租约并等待旧租约到期，或在整个变更期间
保持原租期，完成重挂和读者切换后再缩短。遇到历史点失效时重新获取快照。

静态计算节点使用独立的后台线程续租。每批最多并发请求 16 个端点，
整批时限为 5 秒。租期为零且没有有效旧租约时，无法提供历史保留保证。
此时后台从 500 毫秒开始退避，配置变化可中断旧请求并重试。

## 回退与性能对照

排查 TP 可见性问题时可从 `csn` 切到 `verify` 或 `legacy`。回到标准物理格式需要停用
专用实例，换用默认构建和新的标准集群。独立 PG 基线可用 `make postgres-baseline-v17`。
不支持已有数据原地升级、降级或迁移。

[bench_controls.py](tests/bench_controls.py) 只为基准生成两套可丢弃的对照源码，
分别禁用提交跟踪及相关写入。控制文件版本与正式构建分开，严禁用作服务或恢复工具。
[bench_csn.py](tests/bench_csn.py) 在独立临时集群轮换 A–E，验证事务数和提交状态，
按 pgbench 原始延迟样本计算 P50、P95、P99。运行参数和对照定义见两个脚本的帮助及任务历史。
