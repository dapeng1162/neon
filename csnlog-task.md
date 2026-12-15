# Neon PG17.5 CSNLOG 与 64 位 XID 任务历史

**截至 2026-12-15 10:56（北京时间）**，64 位 XID 和 CSNLOG 已接入 PG17.5 与 Neon，补丁栈共 20 个。独立代码审查已完成，**最终联测和性能验收仍未完成**。

- **已验证**　PG17.5 三种可见性模式各通过核心 222 项和隔离 117 项。恢复 595 项、订阅 460 项通过。标准 PG14–17 首轮确认实际版本，40 项通过。
- **待复测**　0020 初版专用 CI 的 11 项集成通过。新增断言随后在旧构建复现 gRPC 续租线程退出和重启后冻结边界所属库错误。修复后单测已通过，仍需运行最新集群测试及完整 PG17 组合回归。
- **当前阻塞**　10:37 后 ECS 的 SSH 和云助手均无法执行命令。控制面仍显示运行，自动释放时间为 19:00。未重启或新建实例。五组性能对照只完成预检，尚无正式 TPS 和 P99 结论。

接续工作请先看[验收清单](#7-接续时的验收清单)和[本轮实测](#6-本轮执行记录北京时间)。[恢复前的测试](#4-证据与验收边界)用于追溯问题，不能代替最终版本的验收。

| 接续信息 | 内容 |
|---|---|
| 仓库与分支 | Neon，`ltap` |
| 本轮开发基线 | `5165b52` |
| 恢复时的 HEAD | `4d35ecf0f922cb394f9cd771b1999cbc65707046`，基线之后共 11 个提交 |
| 恢复后阶段提交 | `24276ba`、`9e9d335`、`6617791`、`1473404`，均保留在本地 `ltap`，未推送 |
| PG 子模块 | Neon PG17.5，`1e01fcea2a6b38180021aa83e0051d95286d9096`，保留原 gitlink |
| 专用格式入口 | [series.csn](pg_patches/v17/series.csn)、[postgres.mk](postgres.mk)、[make neon-csn](Makefile) |
| 原始会话 | `01a273b2-aa83-7472-878b-08290aedf652`，2026-12-14 |
| 本地恢复资料 | `tmp_check/recovery-01a273b2/`，Git 忽略，清理前另存。其他克隆不会自动获得这些文件 |

## 1. 原始目标与最终设计

这是 LTAP 的事务层前置工程。参考 openGauss 的事务号和 CSN 设计，在 Neon PG17.5 上独立实现。目标是单写多读、持久提交序列、并发提交和低成本的只读快照，同时保持标准版 Neon 可用。本期仅支持新建专用格式集群，不迁移存量数据。Publisher、Parquet、Iceberg、Overlay 和多写不在本期范围。

- **事务号**。逻辑 TransactionId、SQL xid 使用 64 位。V3 放弃直接在每个元组中放两个 64 位事务号，改用堆页 64 位基址和 32 位短 XID。基址调整必须保留完整事务号、CTID 和 HOT 链。冻结、WAL、Redo、扩展和工具要理解相同格式。
- **提交序列**。使用 COMMIT 或 COMMIT PREPARED 的 WAL 记录结束 LSN 作为 CSN。同一事务树中已提交的子事务共用该值，回滚子事务不写入。每个 CSNLOG 槽位 8 字节，CLOG 仍负责区分提交、回滚和进行中状态。恢复时依据 WAL 幂等补写。
- **非阻塞提交**。保留 PG 并行 WAL 插入和 Group Commit。提交预留位置时登记在途状态，允许后续事务先完成。连续前缀 `safe_csn` 不跨过未完成的提交。不得在 COMMIT 刷盘路径增加全局串行大锁。
- **可见性**。TP 保留读己之写和旧快照语义。AP 使用固定的标量安全水位，不等待慢提交。区分本机安全前缀、持久公告及各分片可读位置。跨节点切点须取三者共同覆盖的实际提交结束位置，并通过 LSN 租约保护历史数据。
- **发布与回退**。默认 [series](pg_patches/v17/series) 和专用 [series.csn](pg_patches/v17/series.csn) 隔离构建。计算节点、扩展、工具、Safekeeper、Pageserver 和逻辑复制双方必须匹配。回退使用独立标准版集群和相应二进制，不在专用数据目录上原地降级。

## 2. 2026-12-14 开发轨迹

按提交顺序列出。详细设计、实现取舍和当时的测试证据保存在各提交正文，可用 `git show -s --format=%B <提交>` 查阅。提交数与 PG 补丁数没有一一对应关系。

| 提交 | 主要工作 |
|---|---|
| `f622533` | 固定 PG17 源码、校验摘要，在独立目录重放补丁，保留子模块指针 |
| `bc8ba96` | 引入持久 CSNLOG、连续提交前缀和 AP 快照 |
| `c5a87bb` | 堆页基址、短 XID 变换及独立 WAL 重放 |
| `1b572e5` | pgoutput 和并行订阅端的专用 64 位协议 |
| `e2fd290` | 扩宽 SQL xid、系统目录列，增加专用格式验证目标 |
| `357efe1` | 使用实际分配的完整子事务号核对并行复制保存点 |
| `bcff2fc` | 接入原生 64 位分配器、普通堆读写和 CSN 发布恢复 |
| `1e5bdcc` | 保护历史 SLRU 首次读取、远端段回收与离线跳号 |
| `1de024e` | 接通 Neon WAL、CSNLOG、备份、分支、一写多读与格式握手 |
| `403b636` | 修复跨库提交空洞下并发建索引、重建索引可能漏行的问题 |
| `4d35ecf` | 按页批量写事务树 CSN，增加 WAL 已落盘但尚未写 CSNLOG 的暂停与崩溃测试 |

**恢复时还有 5 个文件未提交**。已暂存 [0011 临时表保留补丁](pg_patches/v17/0011-temp-snapshot-retention.patch)、`pg_patches/v17/series.csn` 和 [csn.py](pg_patches/v17/tests/csn.py)。未暂存 `Makefile` 和 [test_pg_regress.py](test_runner/regress/test_pg_regress.py)，用于隔离构建产物及回归驱动路径。接续前检查 `git status -sb`、`git diff` 和 `git diff --cached`，不要重复应用恢复包中的补丁。

## 3. 中断、恢复与代码复核

2026-12-15 恢复旧会话时，SQLite 返回 code 11。只读检查确认 `thread_history_1.sqlite` 损坏，`state_5.sqlite` 和 `turn_metadata_1.sqlite` 通过 quick_check。磁盘曾接近满载，未证实它是损坏的唯一原因。没有修改运行中的会话数据库。

- 从原始日志解析主线程 7,408 条记录，尾部 2,559 字节仅有零字节和换行。另保存 Worker、Checker 记录、V3 计划、原始要求、分开的暂存与未暂存补丁、历史测试日志以及临时 PG 仓库的完整 Git bundle。
- 清理闲置测试集群、构建缓存及可重建归档，并在 Apple Container 中执行 `fstrim`。Mac 共享卷可用空间从约 2.8 GiB 恢复至约 121 GiB。旧命令里的 `/tmp/ncsn` 等路径已清理，不能直接复用旧的构建产物。
- Main 与独立 Checker 复核了基线到当时工作树的 114 个变更文件。确认核心提交与恢复路径存在，发现跨分片接口、差分验证、监控、版本矩阵及性能证据缺口。旧 [PG 补丁说明](pg_patches/v17/README.md) 中仍称后端为 32 位、未接入 Neon 的文字已落后于实现。
- 本次以固定 PG17.5 源码重新应用 0001–0011。按文件名、内容和可执行位核对，7,013 个受控文件均与保存的 PG 提交 `5ea3298` 一致，仅多出构建脚本生成的 `.neon-patch-id`。补丁准备单测 5 项及 `git diff --check 5165b52` 通过。此结果证明源码可重建，不代表全套运行测试通过。

## 4. 证据与验收边界

下表是**历史运行记录**。日志来自本地恢复目录的 `lab.tar.gz`、`evidence.tar.gz` 和提交正文，不能作为后续改动的验收结论。

| 项目 | 观察结果及限制 |
|---|---|
| PG 核心与隔离 | `joint10.log` 及 `4d35ecf` 记录核心 222 项、隔离 117 项通过，覆盖到 0010。必须用最终补丁栈重跑 |
| 事务树与恢复 | 普通及两阶段提交在发布前暂停，后续同页事务可提交，旧 AP 不前移。2050 个已提交子事务与 COMMIT 结束位置相符，3 个回滚槽为零。另覆盖高于 2^63 的事务号及耗尽边界 |
| 临时表回收 | 修复前旧 AP 快照只能读取 56/10000 行。0011 的定向测试 `tempfix1.log` 通过，覆盖旧快照保留、空洞关闭及快照释放后的回收 |
| Neon 组合测试 | `pytest-integrated.log` 为 33 通过、1 错误。四分片懒加载用例单独重跑通过，组合测试仍需全绿 |
| Neon PG 回归 | `pytest-pgreg10.log` 为 2 通过、1 失败、3 错误。记录包含缺少 `storage_scrubber` 和 `storage_controller` 启动超时。不得跳过 post_checks 来消除失败 |
| 标准格式兼容性 | `std14/15/17` 每份 10 通过，`std16` 为 6 通过、3 失败、2 错误。四份日志的节点全是 PG17。旧脚本固定 `DEFAULT_PG_VERSION=17`，[参数化代码](test_runner/fixtures/parametrize.py) 读取此变量。**尚未证明 PG14–16 运行兼容** |
| 性能 | 仍无可作最终结论的同机基线。V3 建议目标为 CSNLOG 加在途跟踪的 TPS 降幅不超过 10%，P99 增幅不超过 15% |

### 新发现的分区一致性问题

2026-12-15，Worker 在 0011 上复现。先在另一数据库阻塞一个同步提交，随后并发执行 `DETACH PARTITION ... CONCURRENTLY`。表原有分区 1 和 2，TP 可见脱离标记后返回 `[1]`。AP 水位仍在标记之前，应返回 `[1,2]`，普通扫描和缓存计划却均返回 `[1]`。最初复现于 `/tmp/neon-worker-1215/repro.py`，现已加入仓库回归。

重点核对 PG 的 `pg_inherits.c`、`partdesc.c`、计划缓存与分离第二阶段。仅堆元组使用 CSN 判断不足以保证分区选择一致。等待应限制在 DDL 的固定目标上，不能阻塞无关 TP 提交或让 AP 等待慢提交。原 Worker 恢复后交付 [0012](pg_patches/v17/0012-detach-safe-snapshots.patch)，在分区描述及计划选择中处理旧 AP 快照，在 DDL 侧等待固定目标。

## 5. 远端验证环境

用户指定一台 16 核 Spot、60 GiB 系统盘，确认按北京时间 2026-12-15 19:00 自动释放。使用已配置的阿里云 CLI 和 `../aliyun` 的部署经验。以下是创建和复核记录，实际状态须通过云端查询。

| 项目 | 记录 |
|---|---|
| 所在地与规格 | 乌兰察布 C 区，`ecs.c9i.4xlarge`，16 vCPU、32 GiB、x86_64 |
| 系统与计费 | Ubuntu 24.04，PostPaid / SpotAsPriceGo，一块 60 GiB ESSD，随实例释放 |
| 创建及复核 | 北京时间 08:45 创建，10:00 和 10:29 复核为 Running。云端返回 `2026-12-15T11:00Z`，即北京时间 19:00。Spot 可能提前回收 |
| 网络与工具 | SSH 仅开放管理出口 /32。经云助手核实主机公钥。直连超时后使用本机既有代理连接成功。未向公网开放 PG 端口 |
| 初始化 | 系统编译依赖安装成功。登录可见 16 核，根分区可用约 53 GiB。部署目录为 `/opt/neon`、`/opt/setup`、`/opt/logs`，以非 root 用户 `neon` 运行数据库 |
| 资料 | 本机 `tmp_check/ecs-1215/` 为忽略的部署工作目录，含本轮私有状态副本和日志。不要提交连接信息、状态文件或密钥 |

## 6. 本轮执行记录（北京时间）

| 恢复后提交 | 内容与验收边界 |
|---|---|
| `24276ba` | 0011–0020、隔离构建、快照保留、差分验证、DDL 交接和检查点下界。独立 PG 核心、隔离、恢复与订阅通过 |
| `9e9d335` | 跨分片快照和批量历史读取、GC 保护、索引 v16、冻结边界所属库和监控。11 项 CSN 与 1 项普通租约单测通过 |
| `6617791` | 静态计算节点的双协议续租、分片检查、超时及切换取消。10 项单测通过。仍需完整迁移和 GC 联测 |
| `1473404` | 专用 CI、Docker 参数、基线隔离、回归驱动及 A–E 性能对照工具。已把迁移用例纳入 CI，完整新脚本待跑 |

<details>
<summary>展开查看按时间排列的构建、失败、修复与复测证据</summary>

| 时间 | 完成的工作与证据 |
|---|---|
| 09:09 后 | 原 Worker 恢复，0012 的针对性回归、PG 核心 222 项、隔离 117 项、补丁重放及 Ruff 本地通过。专用版后续改动仍需重跑 |
| 09:14–09:17 | ECS 校验源码摘要，安装 Rust 1.88.0 和锁定依赖，Python 依赖检查通过。标准版 PG14–17 及 Neon 含 `storage_scrubber` 构建完成。工作目录下的 `start.rc`、`base.rc` 都为 0 |
| 09:17–09:19 | 新增运行时版本断言，PG14 节点实际报告 `server_version_num=140018`，前 6 项通过。专用版构建和跨分片接口开发中 |
| 09:19–09:23 | `make neon-csn` 成功，专用 PG17 0013 的 catalog 版本为 202406285，已核对 Rust 绑定。新时间线索引 v16 持久化 `pg17_xid64`，挂载前检查，16 项索引兼容性及 8 项 Pageserver CSN 单元测试通过 |
| 09:23 | ECS 标准 PG14 矩阵 10/10 通过，PG15 报告 `150013`。首次并行启动专用测试时，单分片数据库遇到另一个测试的 `/tmp/.s.PGSQL.15003.lock`，四分片及分支通过。改用私有临时目录和回环网络隔离两套集群 |
| 09:24–09:25 | `c13all.xml` 记录专用 PG17 0013 的 7/7 通过，无跳过。覆盖单分片、四分片落后、旧切点、高于 2^54 的 XID、分支、冷启动、两阶段提交、丢失多数派及发布模式。检查了边界输入和 1024 项批量查询 |
| 09:25 | 监控配置渲染通过，标准 PG14–17 各 49 项，专用版 65 项，低版本误启用专用配置时拒绝生成。Worker 在 0015 强制 verify 下本地通过核心 222 项、隔离 117 项和故障注入，已开始 ECS 重建 |
| 09:27–09:31 | 开发中同步 0015 后缺少新测试模块 `csn_visibility.py`，首次中止。改为同步完整补丁和测试，逐文件记录 SHA-256。ECS `wide16.log` 的重建、SQL XID、WAL 恢复、逻辑复制、核心 222 项和隔离 117 项均通过 |
| 09:29 | PG15 矩阵 10/10 通过，PG16 实际报告 `160009`。同机另建未打补丁的 PG17.5 优化构建，用于性能基线 |
| 09:30–09:34 | 远端索引 v16 缺少 ABI 标记时拒绝挂载。CSN 租约限制持久化的 GC 截止点，批量读全程受保护。16 项索引及 8 项 CSN Rust 测试重跑通过。单分片、四分片及 GC、压缩、重启、到期回收联测通过 |
| 09:33–09:34 | 指标联测起初未触发差分检查，断言计数为 0。增加一个持有早期 XID 的并发事务后确认计数上升、差异为 0，导出器 SQL 的 16 列名称及数值检查通过 |
| 09:34 | 本地 0019 全链重放、GNU ld 后端检查、崩溃恢复、事务树、页基址、复制、verify 模式核心 222 项和隔离 117 项通过。ECS 已从 0019 生成独立的优化构建，尚未计入最终回归 |
| 09:35–09:46 | 标准版首轮矩阵完成。`std14.xml` 至 `std17.xml` 各 10 项通过。每组服务器返回的版本依次为 `140018`、`150013`、`160009`、`170005`，修正旧脚本造成的版本误判 |
| 09:35–09:47 | Rust 测试同进程并发运行时，Pageserver 出现 83 个失败。按测试进程隔离全局故障注入后，`rust16ps.log` 中 296/296 通过。其余目标合计 146 项通过。保留原失败记录及重跑条件 |
| 09:44–09:46 | 增加四分片跨表事务、GC 底层压缩及输入上界测试。早期二进制在 `FFFFFFFF/FFFFFFFF` 的对齐判断中溢出。改用低位掩码检查，普通租约与 CSN 租约分别判定，并避免压缩时重复获取读锁。更新后的集群结果待复核 |
| 09:48–09:49 | 同一 ECS 的独立 PG 测试目录逐个核对 19 个补丁摘要。已有 `build19-*` 日志记录 legacy 和 verify 各通过核心 222 项、隔离 117 项，恢复 43 个文件 595 项，订阅 34 个文件 460 项。长空洞测试 12.04 秒内另有 106,920 次提交，818,149 次可见性检查零差异，随后安全水位推进。只用作 PG 证据 |
| 09:49 | 标准版重建成功，开始复测四个版本。修复 Python 类型检查发现的空值处理及测试格式问题，`type19c.log` 中 9 个 Python 文件通过 Ruff、格式和 mypy 检查。测试源码清单由 `src19a` 更新到 `src19b`，仅变更三个 Python 文件 |
| 09:51–09:59 | 早期专用 CI 两次在最大 LSN 用例中失败。第二次同步保留了文件旧时间，Cargo 沿用旧的 `utils`。确认源码哈希一致但编译日志中没有重编该库。下一轮刷新传入文件时间，并核查编译日志、单测及真实 HTTP 请求 |
| 09:54–09:58 | [专用版说明](pg_patches/v17/README.md) 更新。标准格式的 `rust19stdB.log` 显示 Pageserver 独立进程 297 项全过，其他目标及 LSN 测试共 152 项全过。Rust 首次拆分目标时漏了 `pageserver_client/testing`，补上同组功能后重跑 |
| 09:58 | [长空洞压力脚本](pg_patches/v17/tests/csn_stress.py) 在本地 0019 的 GNU ld 包装后端以普通用户运行。12.06 秒内 99 个连接完成 197,109 次后继提交，1,520,160 次差分检查零差异。释放后水位追平，旧快照保持不变。普通后端反测正确报告未命中暂停点 |
| 09:59 | ECS 独立目录 `rel19.rc=0`，完成 release 专用版构建。压测预检核实 A–E 控制文件版本分别为 1700、17062、17063、17052、17052，编译参数相同，预热与实测采用不同种子。每轮记录提交空洞和 WAL 等待抽样，不能据此直接测量自旋锁竞争 |
| 10:00 | 按计算镜像的 PG 配置应用两个 contrib 补丁，安装 contrib 和 Neon 计算扩展。首次使用 VPATH 与原地编译的 PGXS 不匹配，改用独立源码副本。六个扩展建成，10,000 行测试表通过 B 树和堆检查，`compute19b.rc=0`。未构建完整镜像或全量第三方扩展 |
| 10:00–10:01 | 共享工作区补充了 `PG_INSTALL_CACHED` 隔离与四分片写者切换用例。补丁准备单测增至 6 项，12 个 Python 文件通过 Ruff、格式及 mypy，CI 依赖关系及 Jsonnet 格式检查通过。受影响的 16 个 Rust 包通过格式检查。全工作区格式检查只报告未改动的 `libs/remote_storage/src/gcs_bucket.rs` |
| 10:01 | 0019 专用发布版首批 9 项 CSN 集成测试通过，含最大 LSN、单分片及四分片、实际替换存储层的增强 GC 压缩、重挂载及租约到期。后来补充的四分片写者切换用例单独验收 |
| 10:01–10:02 | ECS 上仓库版 `csn_stress.py` 的 `stress19a-pressure.log` 记录 99 个写会话完成 90,090 次后继提交，655,989 次差分检查均一致。空洞期间只有一个例外，采样的 99 个后端内存上下文峰值增长为 0 字节 |
| 10:03–10:06 | 系统盘达到 Pageserver 驱逐阈值，首次 `proof19a` 的四分片写者切换、全量备份在清理时出现告警。释放约 2 GiB 构建缓存空间并使用独立临时文件系统重跑，保留告警检查。`proof19b.xml` 记录 10 项 CSN、全量备份、PITR GC 共 12 项通过，无跳过。四分片用例核对写者切换后两张表在父子事务共同提交前、提交时和后续写入后的全部行 |
| 10:06 | `rust19a.log` 以专用头文件验证 LSN 8 项、CSN 9 项、普通租约 1 项、远端索引 16 项。发布版 PG17 的完整 Neon SQL、核心和隔离组合继续运行，日志为 `full19a.log` |
| 10:07 | 独立复查发现 GC 采样后重挂续租可能赶在持久截止点写入前生效，正在增加二次检查。另在独立 PG17.5 实测同段冻结后，检查点已把 oldestXid 推到 770，oldestClogXid 仍为 730，事务 741 的 SQL 诊断只在重启后返回 NULL。后续补丁将统一 SQL 和历史查询的保留下界 |
| 10:07–10:09 | 专用调试版重编了 `utils`，两个最大 LSN 用例均通过。一次强制压缩耗时 19.47 秒，超过 10 秒租约，后续查询收到 409。改为压缩期间每两秒续租、核对有效期连续且存储层被替换。重启后停止续租，保留到期回收与 409 断言 |
| 10:09 | 二次清理已完成测试的旧编译缓存，根盘可用约 20 GiB。第二批标准 PG15 的 `std19v15.xml` 为 9 项通过、1 项执行失败和 1 项清理错误。级联分支的 pgbench 超时并出现磁盘压力告警，未纳入首轮 40 项。专用 SLRU 也有超时。较早的专用 0016 已通过 Neon 单分片 v1 的 SQL、隔离和核心组合，包含恢复后检查 |
| 10:10–10:12 | 静态只读节点在默认零期限租约下连续请求，单分片一次运行记录 229,850 条零等待日志。四分片的静态节点启动另有超时。开始修复重试策略，并分别检查大 SLRU 备份和停机时长。0019 专用 CI 的 `ci19e.xml` 记录 10 项通过，无跳过，PG 核心 222 项、隔离 117 项通过 |
| 10:11–10:14 | `horizon19b.xml` 复现检查点推进后 SQL 仍返回旧 CSN。引入 0020，补上在线检查点、主备重放和重启回归。GC 发布截止点前在租约锁内重新核对有效切点，新增计划形成后续租的并发测试。ECS 启动 0020 独立 release 与 debug 构建 |
| 10:15–10:17 | 静态续租审查发现新建线程未继承 Tokio 运行时，且无响应的旧连接可能阻止重新配置。为 libpq 和 gRPC 增加零期限恢复、连续续租及固定历史读断言。补测冻结下界所属数据库变化和停机检查点 |
| 10:18–10:20 | 用户将后续测试范围明确为 PG17。ECS 的 `build20` 在 0020 上通过专用核心与隔离、恢复 43 文件 595 项及订阅 34 文件 460 项。三种可见性模式分别通过核心 222 项和隔离 117 项。`build20-pressure` 暂停首笔提交 12.07 秒，99 个并发写者完成 55,737 次后继提交，445,317 次比对零差异，采样内存上下文峰值增长 0 字节。放行后安全前缀追平 |
| 10:20 | `checkpoints20-replay` 在 ECS 同一 PG17 二进制上分别通过在线、关机检查点回放，备库均在本地重启点之前看到新下界。补丁集摘要为 `75b5b61b49855d28640fdd170646f342d49ab9d2819c9ee6ecbbd27d35276218`。Pageserver 改为成对维护 `oldestXid` 与 `oldestXidDB`，补充较旧、相等、推进三个边界和冷启动用例，待运行 |
| 10:20–10:22 | 对照清单核实独立目录 `csntap` 的 20 个补丁及顺序。第二批工作树快照 `src20b` 共 68 个文件，清单 SHA-256 前缀为 `bed5f300a821`。ECS `type20b` 通过补丁准备单测 6 项、14 个 Python 文件的 Ruff、格式和 mypy 检查，以及 CI 依赖和 Jsonnet 格式检查。静态续租线程已增加运行时和请求期限，独立复查发现还需拒绝不完整的分片配置 |
| 10:23 | 0019 发布版 `relint19.xml` 共 41 个不同用例，36 个从执行到清理全通过，4 个功能断言通过但清理失败。四分片懒加载的历史节点启动超过 90 秒且清理失败。共 5 个清理错误，含磁盘压力和 Pageserver 未在期限内退出。保留原始日志和 XML，清理测试集群后系统盘可用约 21 GiB。计划保留原超时、日志和退出检查重跑 |
| 10:24–10:26 | 用新用例反测 `src20a` 二进制。`neg20.xml` 记录 `test_static_lease_retry_after_zero_ttl` 的 libpq 通过，gRPC 的后台线程首次请求时 panic。用 `test_csn_checkpoint_horizon` 新建另一个数据库并冻结其他库，冷启动后 `(oldestXid, oldestXidDB)` 实际为 `(758, 1)`，应为 `(758, 16384)`。修复候选 `src20d` 的清单 SHA-256 前缀为 `9960d040a228`，补入检查点所属库、租约线程运行时、限时并发和零期限跨机时钟偏差处理 |
| 10:26 | 静态节点续租新增切换检查。旧请求未完成时每 100 ms 比较连接与授权信息，配置变化就取消旧请求，重新申请。正常等待使用条件变量。迁移回归只接受切换后的新成功日志。ECS 独立发布构建 `release20b` 的源码清单摘要为 `82e79fe420e39619f70cdfc4364173f58e02fa34a7d9f0b2a74cb67e55333324` |
| 10:27 | 0020 的 `contrib20` 未预载 `neon_rmgr`，WAL 读取报告资源管理器 134 未注册，影响 amcheck、pg_walinspect、test_decoding 和 bloom。用专用版的绝对路径预载后，`contrib20b` 在 `verify` 模式下通过 180 项回归和隔离用例、14 个 TAP 文件 390 项断言，保留原断言及预期输出 |
| 10:26–10:29 | `ci20main.xml` 的 11 项初版专用集成通过，尚未包含 `neg20` 中的增强断言。修复后的 `compute20d` 通过 11 项 CSN 和 1 项普通租约单测。`ci20e` 补入配置切换后，通过静态续租 10 项单测，覆盖两种协议、分片完整性、并发上限、时限、取消与释放连接 |
| 10:29–10:31 | `type20f` 通过 6 项准备单测、14 文件 Python 检查、CI 和 Jsonnet 检查。高位 XID 用例实测 1 次页基址变换耗时 4.54 微秒，7 次冻结，1 次预期的编码失败触发安全回退，核对持有旧快照时新旧值和 MultiXact。独立 Checker 复查 0011–0020、构建隔离、静态续租和对照脚本，未发现新增阻塞项 |
| 10:31 | `bench20try` 在一台 ECS 上轮换 5 组，4 个客户端、1 秒预热和 2 秒测量，控制文件版本与提交检查全部通过。仅作预检。后续统计中 `pg_stat_slru.other` 含 CSNLOG，不能用作独立命中计数。WALInsert 和 WALWrite 的等待抽样不覆盖 WAL 位置预留的自旋锁 |
| 10:32–10:33 | 0014 补齐最后一个补丁块的上下文，补丁集摘要改为 `646c6701866cc3d729d79ee2f1920298369afbd6e2b1043dbc15bd3bbfdb8c3b`。补齐校验目录的 `vendor/revisions.json` 后，`replay20g` 独立重放并核对 7,013 个文件的路径、执行位和内容，调整前后源码树摘要均为 `97dadbf031e84eef10c7a2f1844cce970064aebf36c941b03fc79384c2b07aff`。在 `ltap` 提交 `24276ba` |
| 10:34–10:36 | 独立 `main20rel` 在 ECS 上完成 0020 初版的全新 release 构建。启动最新清单 `src20g` 的增量重建，清单 SHA-256 为 `21877d146ddd3559b7ce7d6f700ed313adf0d8ab565adfe7d46c3c19afe1f937`。本地补丁准备测试 6 项、受影响的 17 个 Rust 包格式、`git diff --check 5165b52` 和仓库连通性检查通过 |
| 10:37–10:41 | 编译与多组回归同时占用内存。最低观测可用约 1.2 GiB，启用了 2.25 GiB 临时交换文件，未改持久设置。之后 SSH 连接超时，云助手报 `ClientNotRunning`，控制面仍显示 Running。监控记录 10:40–10:41 读盘约 159 MB/s，写盘为零，原因有待主机日志确认。未另开实例 |
| 10:40–10:41 | 在本机从固定 PG 子模块重跑 `make PG_V17_SERIES=series.csn postgres-check-patches-v17`，并在一次性目录独立生成整棵树，两个摘要与 ECS `replay20g` 一致。核对本地 XML 归档，`relint19` 有 41 个不同用例，其中四分片副本的同一用例同时记录了执行失败和清理错误 |
| 10:45 | 独立 Checker 复核跨分片切点、GC 发布锁序、租约、索引 v16 和检查点冷启动，未发现新增阻塞级代码问题。补充缩短租期后立即重挂的限制，并按执行与清理分别核对 XML 数量。PG17 迁移联测还需单独检查 `test_readonly_node_gc` |
| 10:46–10:48 | 保存本地临时 PG 工作树差异、脚本和构建日志至 `tmp_check/ecs-1215/worker-saved/`。校验变更可逆后用 `make clean` 回收约 280 MiB。独立生成 B、C 两组控制源码，输入校验和 7 个反例通过 |
| 10:54–10:56 | 在临时目录单独验证 PG17 回归驱动路径函数的 18 种组合及 6 个源码缺失场景，未启动数据库。为构建单测增加原始基线开关断言，6 项单测通过。专用 CI 加入 `test_readonly_node_gc`。Checker 复核后未发现新增阻塞项。清单 `src20h` 的 SHA-256 前缀为 `4f53d5e78996`，与 `src20g` 相比只改变运行说明、测试和 CI 脚本 |
| 10:56 | 中断前 `relpg19` 的单分片 v1 核心回归执行通过，清理时因磁盘压力日志报错。新版 `main20g`、`ci20e`、完整发布版回归都尚未取得最终退出码。未把未完成任务或早期版本的结果计入最新版本验收 |

</details>

### 最新补丁和审查发现

| 补丁 | 问题与处理 |
|---|---|
| 0011–0012 | 保留旧 AP 对临时表和分区的可见性，覆盖分区分离待完成期间的扫描及计划选择 |
| 0013 | `pg_catalog.pg_csn_stats()` 返回精确事务号、基址、提交水位、空洞和差分计数。Prometheus 会舍入大整数，精确比对使用 SQL |
| 0014–0015 | TP 快照保存已完成提交的最大结束位置和被越过的在途提交位置，提供 `legacy`、`verify`、`csn`。故意制造缺失记录时 verify 可报告不一致。修正已回滚子事务的提示位和索引清理 |
| 0016–0017 | 加入 AP 快照导入导出和串行化隔离检查。复现旧快照导入前临时表被 VACUUM 回收，期望 10000 行却得到 0 行。显式拒绝导入 AP 后访问临时关系，保留本地 AP 和标准 TP 行为 |
| 0018–0019 | 同一 `xmin` 下，TP 的直接查询返回分区 1，通用计划却返回 1 和 2。另复现导入快照转交后 DDL 过早完成导致漏行。修正计划复用和等待，回归覆盖 TP/AP 两次转交与 DETACH、并发建索引、并发重建索引的六种组合 |
| 0020 | 同一物理段内仍有旧 CSN 槽位时，主库与重放端的 SQL 诊断还须遵守最近检查点的 `oldestXid`。历史 API 按查询切点使用当时的检查点，旧切点仍可返回其当时保留的提交 |

本轮日志的私有镜像位于 `tmp_check/ecs-1215/logs/` 和 `tmp_check/acceptance-1215/logs/`，按阶段同步。10:37 时，完整的 `main20rel.log`、`main20rel.rc=0` 与 `main20g.log` 起始记录在后一目录。文件名里的数字表示补丁阶段，`std14` 至 `std17` 表示标准服务器版本。复核时以相应的构建哈希、退出码和 XML 为准。

### 重挂载时的租约边界

普通租约与精确 CSN 租约都依赖内存表和重挂载后的 GC 宽限期。宽限期按当时的配置计算。若先发放 60 秒租约，再改成 1 秒并立即重挂，GC 可能在旧租约承诺的 60 秒结束前回收历史。此结论来自代码审查，未在 ECS 动态复现。变更前先让旧租约到期，保持各节点时钟同步。详见[运行说明](pg_patches/v17/README.md#跨分片安全读取)。

## 7. 接续时的验收清单

| 状态 | 任务 | 结论或待办 |
|---|---|---|
| 已完成 | 恢复与清理 | 已保存任务资料、补丁和测试证据。SQLite 历史库损坏仍在，未尝试原地改写 |
| 已完成 | 重新构建与 PG 正确性 | 补丁可重放。0020 覆盖临时表、分区、导入快照、并发索引、事务树、两阶段提交、恢复及订阅。三种可见性模式均有运行记录 |
| 已实现，复测中 | 安全读取和监控 | 复测 `csn_snapshot`、`csn_lookup` 的公共可读位置、分片滞后、原子可见性、租约、GC、写者切换、历史分支和 16 项 SQL 指标。专用 [test_csnlog.py](test_runner/regress/test_csnlog.py) 不能跳过 |
| 等待恢复 | 最终构建的集成回归 | 只补测 PG17，覆盖标准版、Rust 测试、专用 CI、Neon PG 回归和分支恢复联测。保留 `post_checks` 与远端存储检查。确认扩展和容器验证范围 |
| 待实测 | 性能 | 同机轮换 A 原版、B 仅 XID64 和页基址、C 加 CSNLOG、D 加在途跟踪、E 加 CSN 可见性。记录样本、分位数、WAL、空间及 D/B、E/A 差异。试运行数据不计入性能结论 |
| 代码审查完成 | 交付 | 四个本地功能提交含中文设计和验收边界，PG 子模块指针保持不变。仍须补入最终集成及性能证据，并复核后续差异。未构建完整 Docker 镜像或运行全部第三方扩展 |

### 可重放的本地检查入口

在 Neon 仓库根目录执行。PG 运行测试须用普通用户并安装项目依赖。两套 PG17 二进制、数据目录与扩展不可混用。

```bash
git status -sb
git log --oneline --reverse 5165b52..HEAD
git diff --check 5165b52
python3 -B -m unittest scripts.test_prepare_postgres
make PG_V17_SERIES=series.csn postgres-check-patches-v17
# 如需下方 TAP 和 contrib 检查，在首次配置 PG17 时一并启用
make -j4 POSTGRES_VERSIONS=v17 PG_CFLAGS='-O1 -g1 -fsigned-char' \
    PG_CONFIGURE_OPTS='--enable-debug --with-openssl --enable-cassert --enable-depend --with-libseccomp --enable-injection-points --enable-tap-tests' \
    postgres-check-csn-v17
make -j4 neon-csn
```

在 Linux 下从新的构建目录开始，安装 TAP 测试和 libseccomp 依赖。已有的 PG 配置不会自动启用新选项。PG17 的 `contrib` 临时安装目录不包含独立构建的 Neon 扩展，因此用绝对路径预载。

```bash
export PATH="$PWD/pg_install/csn/v17/bin:$PATH"
export LD_LIBRARY_PATH="$PWD/pg_install/csn/v17/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export LC_ALL=C TZ=UTC
for module in contrib/pg_stat_statements contrib/hstore src/test/modules/injection_points; do
    make -s -j4 -C "build/csn/v17/$module" install
done
make -s -j4 -C build/csn/v17/src/test/regress all
printf "%s\n" "shared_preload_libraries='neon_rmgr'" "csn_visibility='verify'" > build/csn/verify.conf
for suite in recovery subscription; do
    TEMP_CONFIG="$PWD/build/csn/verify.conf" make -s -C "build/csn/v17/src/test/$suite" PROVE_FLAGS=-j2 installcheck
done
pkglibdir=$(pg_install/csn/v17/bin/pg_config --pkglibdir)
printf "%s\n" "shared_preload_libraries='$pkglibdir/neon_rmgr'" "csn_visibility='verify'" > build/csn/contrib.conf
TEMP_CONFIG="$PWD/build/csn/contrib.conf" make -s -j3 -k -C build/csn/v17/contrib check
```

上述命令是接续入口，实际执行结果以分阶段记录为准。最终验收需要同时提供所测提交、工作树差异、构建配置和测试日志。

## 8. 在同一台机器复测性能

用普通用户从 Neon 根目录执行。工作目录要在仓库外的同一块测试盘上，保留完整日志和结果后再清理。A–E 均使用 PG17.5，编译参数相同。B 和 C 只用于一次性本机性能对照，不能用于业务、复制、恢复或历史读取。

| 组别 | 物理格式与提交路径 | TP 可见性 | 控制文件版本 |
|---|---|---|---:|
| A | 固定版本的原始 PG17.5 | 原生 | 1700 |
| B | 64 位 XID 和堆页基址，停用 CSNLOG 写入与在途跟踪 | legacy | 17062 |
| C | B 加 CSNLOG 写入 | legacy | 17063 |
| D | 正式专用后端，含 CSNLOG、在途跟踪和安全水位发布 | legacy | 17052 |
| E | 与 D 使用同一个二进制 | csn | 17052 |

<details>
<summary>展开查看构建和运行命令</summary>

```bash
set -euo pipefail
repo="$PWD"
work=$(mktemp -d "${TMPDIR:-/var/tmp}/pg17-csn-perf.XXXXXXXX")
echo "$work"
python3 -B scripts/prepare_postgres.py "$work/pg" --series series.csn
source17="$work/pg/postgres-src/v17"
python3 -B pg_patches/v17/tests/bench_controls.py "$source17" "$work/controls"

build_csn_variant() (
    mode=$1
    src=$2
    prefix="$work/perf-$mode"
    mkdir "$work/build-$mode"
    cd "$work/build-$mode"
    "$src/configure" --prefix="$prefix" --without-icu --without-readline \
        --with-openssl CFLAGS='-O2 -g0 -fsigned-char'
    make -s -j4
    make -s -j4 install
    if test "$mode" != A; then
        mkdir "$work/ext-$mode"
        make -s -j3 -C "$work/ext-$mode" -f "$repo/pgxn/Makefile" \
            PG_CONFIG="$prefix/bin/pg_config" neon_rmgr
    fi
)
build_csn_variant A "$repo/vendor/postgres-v17"
build_csn_variant B "$work/controls/B"
build_csn_variant C "$work/controls/C"
build_csn_variant D "$source17"

python3 -B pg_patches/v17/tests/bench_csn.py "$work" "$work/preflight" \
    --scale 1 --rounds 1 --clients 4 --warmup 1 --seconds 2
python3 -B pg_patches/v17/tests/bench_csn.py "$work" "$work/results" \
    --workload simple-update --scale 10 --rounds 5 --clients 1 16 64 \
    --warmup 10 --seconds 30
```

</details>

正式对照须独占机器。每轮重建集群，开启 fsync、整页写和同步提交。预热与实测采用不同种子，同轮各组种子相同。各组轮换出场顺序，按同一并发度下五轮中位数计算相对变化。预检不计入结果。D/B 衡量 CSNLOG 与在途跟踪开销，V3 首轮建议目标为 TPS 降幅不超过 10%、P99 增幅不超过 15%。E/A 衡量专用格式整体开销。

保留 `config.json`、`results.jsonl`、`medians.json` 和每轮 pgbench 输出。分位数来自实测期逐笔延迟。仅在独立环境使用 `pg_stat_slru.other` 增量估计 CSNLOG 活动。每 200 毫秒抽样 WAL 等待者和空洞，可能遗漏短事件，不能据此判断 WAL 预留自旋锁没有竞争。可见性正确性另由 verify、暂停和故障注入验证。
