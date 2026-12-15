# 验证矩阵

2026-12-15，编码前。基线 720a7c0c + PG17.5 series.csn 0001–0023，专用安装、独立临时数据目录。Maven Java 17+，ECS JDK 21。用 Maven 日志、测试计数、实际 SQL 输出、读回值、基准各轮原始值和代码摘要留证。以下均需通过，失败、中断或未执行不计通过。

| ID | 目标 | 验证方法及失败判据 | 状态 |
| --- | --- | --- | --- |
| V0 | 全部，规划 | verifier 检查需求、源码、契约、依赖、反例和可测性 | PASS |
| V1 | T1/T3 AC1 C1 | 独立构建 PG17 dedicated 与 testing Neon；核对原构建、PG、存储和 TP 零改动。非专用版本拒绝。 | PASS |
| V2 | T1/T3 AC2 C2 | 在 PG17 验证跨表事务提交前后、回滚和子事务、锁竞争与重写、并发取数、提交空洞、持久滞后或超时。比对完整快照，失败旧组不动。 | PASS |
| V3 | T1/T3 AC2/4/6 AD1 | 检查类型、超限、RLS、对象拒绝、DDL 竞态、精确 LSN、不同源和断开处理。 | PASS |
| V4 | T2/T3 AC3 C3 | 真实 V3 元数据、行 ID、Parquet、DV 读回。重复、NULL、TOAST、更新、跨两次删除同文件、无变、空表均不重不漏。 | PASS |
| V5 | T2/T3 AC4 AD2 | CREATE/ADD/DROP/RENAME/TYPE/TRUNCATE/重建，旧字段 ID 和历史读不变。 | PASS |
| V6 | T1/T3 AC5/6 AD3 | CAS 竞争、相同和倒退切点、暂存后失败、重启、历史与部分不可见、异常 HTTP 和拒写。 | PASS |
| V7 | T1/T3 AC3/5 | 真实 Iceberg RESTCatalog 固定 namespace，跨发布及关闭 TP/Pub 后仍读对两表，S3 兼容端点与 file 路径。 | PASS |
| V8 | T3 AC1/2/5/7 | ECS 真实 Neon 写者 + Publisher + REST 端到端，检查运行说明、git diff --check、Maven 全部测试，涉及 Python 时 Ruff、mypy。 | PASS |
| V9 | T3 AC7 | ECS 同一 PG17 专用版，基线无进程 vs 常驻发布，独立集群 pgbench 4 客户端单行随机 UPDATE，1 万行，5 轮交替每轮至少 15 秒，间隔 5 秒，确保各启用轮有成功推进。每轮 TPS、事务 P99 原始延迟，分别取中位数，吞吐下降或延迟上升每项不得超过 20%。记录负载波动与发布成本。 | PASS |
| V10 | T4 全部 | verifier 核对整个工作树、独立复验核心测试并检查原始结果，无未解决阻塞。 | PASS |

## 规划审查及证据

v1 经 review 独立通过。测试任务和历史结论分开记录。

V0，review 只读核对七份文档、P0 原文、专用补丁和库实现。PG17 pquery.c:1727、predicate.c:1758、xid8funcs.c:722/752、xlog.c:5160、walproposer_pg.c:96/239 确认预锁与持久水位。Iceberg BaseMetastoreTableOperations、BaseDVFileWriter:99、BaseRowDelta:78 确认暂存和替换可行。V3 需验空表来源 OID，V4 需验共享 Puffin，V5 需验空差分加列新 schema-id，V6 同切点换源须拒绝。V1–7 实施者开始自检准备，仍无实现通过结论。

T2 初测 4 项通过（/tmp/ltap0/warehouse-test/run.log）。T3 开始，基线 ECS 核心 222、隔离 117、Rust 定向 46 已通过，尚待 Neon 结果。原始套件日志 /opt/ltap-p0-720a/suite.log。

- E1。ECS PG17.5 1e01fce+a983b2c600af 构建，GCC 13，testing、assertions，PG_CFLAGS=-O1 -g1 -fsigned-char。在已按 poetry.lock 安装的 /opt/venv 内直接执行 bash scripts/check_csn.sh，退出 0。PG 核心 222、隔离 117、Rust 8+10+11+1+16，Neon 15/15 通过，无跳过。见 /opt/ltap-p0-720a/suite.log、suite.rc、src/build/csn/reports/csn.xml。原构建和运行路径无改动，此为源端基线检查。
- E2。source_worker 的 /tmp/ltap-t1/ 下 std.log 验证 PG17 普通版拒绝，remap.log 验证 schema 互换后空表和非空表均拒绝。adversarial/hole.py 人工 SyncRep 空洞使 once 报错，SQLite 保持 0/159C9C8，解除后 0/15ADF60。durable.py 暂停隔离实例 walwriter，150ms 超时、终止发布会话均不推进，恢复后 0/15AE078。见 hole.log、durable.log。
- E3。iceberg_worker 的 /tmp/ltap0/it-test/ 内 JDK17 Maven 3.9.11，mvn -o test 首轮 8/8，mvn -o -Dtest=IntegrationIT test 使用本地 PG17 专用实例和 file、Moto 5.0.6 分别 1/1。见 all.log、final-file.log、final-s3b.log。Moto 首试不能处理 SDK 分块校验，见 /tmp/ltap0/warehouse-test/s3-test.log，仅模拟端点设置 AWS_REQUEST_CHECKSUM_CALCULATION=WHEN_REQUIRED 后重跑。未在产品中修改 SDK 默认值。

V4、V5 提交独立验收。T1 REST 相关结果在子 namespace 改动后重新核实。V9 仍为单一轻量场景。
E4。T1 最终 /tmp/ltap-t1/unit3.log，CatalogTest、RestServerTest 共 4/4，源文件摘要见 hashes。V1–7 交 review 复验。

E5。review 在 /tmp/ltap-v0-bC5hzi6C 隔离复验 JDK 17.0.11、Maven 3.9.11，mvn -o test 8/8，独立 PG17 CSNLOG 的 mvn -o -Dtest=IntegrationIT test 使用 file 与 Moto 各 1/1，均退出 0，无跳过。核实 E2–4，V1–6 核心通过。V7 FAIL，schema-check.log 证明 ApRead 按 Record.toString 打印一列表的存活行时多输出了 _pos，需重跑展示及受影响集成验证。

## ECS 与本地交叉验证

E6，单一 TP 场景。ECS 专用 PG17.5 断言构建，单独 initdb，预载 neon_rmgr，wal_writer_delay=20ms，未连 Safekeeper。A 为 720a7c0c 无 Publisher，B 相同二进制加常驻 Publisher（本地 file、间隔 5s、Xmx768m）。每轮新建 10000 行主键表，fillfactor=70、关闭该表 autovacuum，VACUUM ANALYZE、CHECKPOINT、预热 3s。pgbench -n -c 4 -j 4 -M prepared --random-seed=4136 -T 20 -l，每次随机一个 id，balance 加一。10 次连续串行 A1 B1 至 A5 B5，逐轮校对原始日志条数、实际余额增量和退出状态，每个 B 轮写入 4 个不同 CSN。P99 取每轮升序第 ceil(0.99n) 项，单位微秒。测试后只改了未启动的 REST 服务子目录查找和 AP 测试展示，性能路径字节一致。

| 轮 | A 事务数 | B 事务数 | A TPS | B TPS | A P99 | B P99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 204552 | 213376 | 10228.36 | 10669.78 | 1236 | 1114 |
| 2 | 236189 | 243673 | 11810.47 | 12184.80 | 946 | 917 |
| 3 | 231851 | 243600 | 11591.66 | 12181.10 | 3597 | 2411 |
| 4 | 231815 | 243905 | 11591.70 | 12196.46 | 3839 | 2938 |
| 5 | 231460 | 243700 | 11573.92 | 12185.82 | 3023 | 1745 |
| 中位数 | | | 11591.66 | 12184.80 | 3023 | 1745 |

按基线分母，吞吐降幅 −5.12%，P99 增幅 −42.28%，均未超过 20%。A、B 的 P99 范围分别为 946–3839、917–2938 微秒，后几轮均明显波动。没有因果证据表明发布能提速。所有 B 轮都在首次发布后开始测量，预热及缓存状态可能影响结果。此对照只用于检查小表写入的退化上限，不外推到 Neon 集群或大表。原始命令、单次日志与版本见 ECS /opt/ltap-p0-720a/measure.py、perf1.log、perf1/、perf1-version。

E7。ECS 首轮在真实 PG17 Neon 写者和 Moto S3 上以 Java 21 执行 Maven 单测 8/8、IntegrationIT 1/1。独立临时 pytest 驱动在 46 个对象增长至 47 时强制终止 Publisher，旧组未变，重试成功，停 Compute 并重启 REST 后另启不含 PG 配置的 JVM，读取 0/15E4790 的两表 17 及 0/15E48C8 的两表 28。首轮无旧文件存活行，未覆盖 E5 的展示错误。

E8。iceberg_worker 在 /tmp/ltap0/ap-check.smjm/baseline.log 以新回归测试在旧打印逻辑复现多列问题，修复后 fixed.log 单测 9/9。主会话在工作树 ltap/ 执行 mvn -o test dependency:build-classpath -Dmdep.outputFile=target/cp，退出 0，9/9 无跳过，/tmp/ltap0/main-unit.log。当前源码在 ltap 下用 find src -type f | sort | xargs sha256sum | sha256sum，摘要 b3ecec10f2bd，pom.xml 摘要 66b4b3f3706f。

E9。主会话在 ECS 独立目录 /opt/ltap-p0-720a/verified 核对上述两项摘要相同。runfinal 用 JDK 21、Maven 3.9.11 执行 mvn -B -o -ntp test dependency:build-classpath -Dmdep.outputFile=target/cp 通过 9/9。PG17 testing Neon 的 neon_simple_env 在独立临时测试驱动中启动写者和 Moto，并在该环境执行 mvn -B -o -ntp -Dtest=IntegrationIT test 通过 1/1。随后 CLI 发布 orders 和 payments，保留 99、更新 17 到 28。在 SQLite 写锁下等对象数从 46 增至 47，SIGKILL Publisher，确认旧 head 未变，重发并确认 pg_published_csn 覆盖新切点。停 Compute、重启 REST、去掉 PG 配置，两个新 AP JVM 分别读出 0/15E4828 两表均为 {17,99} 与 0/15E4960 两表均为 {28,99}。没有额外 _pos。pytest 1/1，退出 0、无跳过，dateutil 与 botocore 有 24 个弃用告警。ECS 原始日志 fixed.log、fixed.rc、ltap.xml。上述日志、临时测试驱动、PG 回归证据和性能样本复制到本机 /tmp/ltap0/evidence/ 供复核。仓库未引入 Python 改动。检查新增文件空白、git diff --check 及文档相对链接均通过。

V7–10 进入独立复核。未接真实云 S3，没有 Spark 或 Trino 兼容性结论，没有长时间压力或自动 GC 验证。

## 最终结论

E10。主会话用隔离的 PG17.5 专用库执行 [运行说明](../../../ltap/README.md) 全部示例块，只替换端口并用 Maven 离线缓存。建表、两次发布、REST 查询与两代 AP 读回均成功，依次为 open/500、open/500、paid/600，退出 0，见 /tmp/ltap0/doc-check.log。git diff --check、逐个新增文件 no-index 空白检查、相对链接及未改变已有文件检查通过。

E11。review 在 /tmp/ltap-final-aFHvnSXN 以源码 b3ecec10f2bd 复跑 Maven 单测及构建类路径，9/9，退出 0。独立检查新增文件和 E1–9 的相关证据。确认 E5 反例在旧逻辑失败，修复后真实删除向量的存活行不再显示内部列。远端由主会话运行，review 在本机解析测试 XML、查阅日志与临时驱动，并独立重算 40 份事务日志，共 2,324,121 个事务，0 失败，复核每个启用轮的完整切点。review 本人未登录 ECS。

| 验收 | 结论与证据 |
| --- | --- |
| AC1 | PASS，E1、E2、E11，原有提交、存储和构建无变更。 |
| AC2 | PASS，E2、E5、E9，跨表一致性、空洞、断开、公告滞后均验证。 |
| AC3 | PASS，E3、E5、E8–9，V3、Parquet、DV、TOAST 与重复行读回。 |
| AC4 | PASS，E2、E5、E9，支持范围内 DDL 同步，拒绝不支持对象，历史可读。 |
| AC5 | PASS，E9–11，停 Compute 的独立读及固定切点通过。 |
| AC6 | PASS，E2、E4–5、E9，故障隔离、身份校验、CAS 和重启。 |
| AC7 | PASS，E6、E10–11，单一轻量 TP 对照未超限，说明可复现。 |

主会话自检与独立验收均通过。P0 每轮全量读取小表组，使用单机 SQLite，保留所有历史与失败暂存对象。对象存储实测为 Moto S3 兼容端点。未验证生产云服务、其他分析引擎、长时间大表负载或集群性能。
