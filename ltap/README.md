# 用 PG17 CSNLOG 发布一组 Iceberg V3 表

这个独立模块用于验证 [LTAP P0](../docs/features/ltap-p0/GOAL.md)。纯 TP 无需构建或启动它。Publisher 在一次只读安全快照里读取一个 schema，等提交公告持久后，把变化写入 Parquet 和 Puffin 删除向量。只读 Catalog 通过一个不可变的 namespace 发布整组结果。分析端只需要 REST 地址和对象读取权限。

## 准备

使用 JDK 17 或更高、Maven 3.9、[PG17 CSNLOG 专用版](../pg_patches/v17/README.md) 的 UTF8 主写实例。使用直连会话。以下在仓库根目录执行，示例假设已设置 `PGUSER`，以及需要时的 `PGPASSWORD`。源账号需有 schema 和所有源表的读取权限，独立 PG 还需能执行 `pg_control_system()`。

```bash
cd ltap
mvn test dependency:build-classpath -Dmdep.outputFile=target/cp
CP="target/classes:$(cat target/cp)"
export LTAP_JDBC_URL=jdbc:postgresql://127.0.0.1:5432/postgres
export LTAP_SCHEMA=sales LTAP_GROUP=sales_demo
work=$(mktemp -d)
export LTAP_CATALOG="$work/catalog.db" LTAP_WAREHOUSE="file://$work/warehouse"
```

使用真正的对象存储时，在首次发布前将 `LTAP_WAREHOUSE` 改为独占的 `s3://bucket/prefix`，配置区域和 AWS SDK 默认凭据链。桶需预先存在。S3 兼容服务可指定 `LTAP_S3_ENDPOINT` 启用路径式寻址。Publisher、REST 和读者使用相同端点。仅 Moto 5.0.6 模拟测试另设 `AWS_REQUEST_CHECKSUM_CALCULATION=WHEN_REQUIRED`，避免其分块校验兼容问题。

## 首次发布和更新

在测试库中创建一个新 schema。例如在上述 JDBC 指向的同一个库执行以下 SQL。

```sql
BEGIN;
CREATE SCHEMA sales;
CREATE TABLE sales.orders(id int, note text);
CREATE TABLE sales.payments(order_id int, cents bigint);
INSERT INTO sales.orders VALUES (1, 'open');
INSERT INTO sales.payments VALUES (1, 500);
COMMIT;
```

`once` 成功时输出组名、CSN、固定 namespace 和表数，失败时以非零状态退出。`serve` 不需要源端连接。下面在同一个 shell 中启动测试服务。

```bash
java -cp "$CP" io.neon.ltap.Main once
env -u LTAP_JDBC_URL -u PGUSER -u PGPASSWORD java -cp "$CP" io.neon.ltap.Main serve &
server_pid=$!
base=http://127.0.0.1:8181
curl -fsS --retry 8 --retry-connrefused "$base/v1/groups/$LTAP_GROUP" > "$work/first.json"
ns=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["namespace"])' "$work/first.json")
java -cp "target/test-classes:$CP" io.neon.ltap.ApRead "$base" "$ns" orders payments
```

再在源库执行一个跨表事务。

```sql
BEGIN;
UPDATE sales.orders SET note = 'paid' WHERE id = 1;
UPDATE sales.payments SET cents = 600 WHERE order_id = 1;
COMMIT;
```

```bash
java -cp "$CP" io.neon.ltap.Main once
next=$(curl -fsS "$base/v1/groups/$LTAP_GROUP" | python3 -c 'import json,sys; print(json.load(sys.stdin)["namespace"])')
java -cp "target/test-classes:$CP" io.neon.ltap.ApRead "$base" "$ns" orders payments
java -cp "target/test-classes:$CP" io.neon.ltap.ApRead "$base" "$next" orders payments
kill "$server_pid"
```

第一个 namespace 仍读到 open 和 500，第二个读到 paid 和 600。示例客户端 [ApRead](src/test/java/io/neon/ltap/ApRead.java) 通过 Apache Iceberg 的 RESTCatalog 加载两张表。外部引擎需要支持 Iceberg V3 和 Puffin DV。直接读取 Parquet 会看见已经删除的行。

## 长期运行的边界

- 用 `java -cp "$CP" io.neon.ltap.Main publish` 串行运行微批，保持 `serve` 单独运行。每轮结束后等待 `LTAP_INTERVAL_SECONDS` 秒，默认 15。失败后下一轮从新连接和最新已发布状态开始。默认等待持久公告 `LTAP_WAIT_MS=10000` 毫秒。并发 DDL、提交空洞和源端超时可能推迟发布，间隔不代表新鲜度保证。
- 组名、schema、表和列名使用 `[a-z_][a-z0-9_]{0,62}`，排除系统 schema 和 Iceberg 保留列。支持普通持久 heap 表，类型为 int2、int4、int8、bool、text、varchar、bpchar、bytea。视图等非源对象忽略。分区、继承、外表、RLS、unlogged、零列或不支持类型会阻止整批发布。目录变更在下个成功切点体现。尾部加列保留字段 ID，重建、改名和不兼容变更使用新表身份。历史读始终绑定原元数据。
- 每轮全量读取源组，按上一快照可见行做多重集差分，不要求主键。默认上限为整组 `LTAP_MAX_ROWS=100000`、`LTAP_MAX_BYTES=67108864`。字节是保留数据的估算，单值、JDBC 缓冲、差分和文件写入还有额外内存开销。请给 JVM 留出余量。读事务会持有表的 ACCESS SHARE 锁，可能延后需要排他锁的 DDL。
- 一次分析先取一次 `GET /v1/groups/{group}`，保存返回的 `namespace`、`csn` 及 `tables` 中的十进制快照 ID 字符串。所有表用同一个 namespace。未变表可复用旧快照，单表 summary 的 `safe_csn` 和 `safe_commit_lsn` 表示它上次变化的切点。同步范围是单个数据库内的单个 schema。
- REST 只实现读取所需的配置、namespace、列举与加载表接口。默认在 127.0.0.1 监听 `LTAP_PORT=8181`，无鉴权，限可信测试环境。本地 file 模式要求相同路径可读。SQLite 需可靠本地文件系统，Publisher 和 REST 使用相同路径，S3 和 SQLite 都需保留，禁止直接改写底层对象。
- 组绑定源时间线、数据库、schema 和存储配置。换分支、恢复到别的历史或重置独立集群时使用新组。旧组的快照和失败暂存对象均不自动清理。当前没有压缩、过期回收或高可用 Catalog。停用时停止两个进程即可，重启沿用原配置。

## 验证

`mvn test` 执行无 PG 依赖的单测。设置 `PGUSER`、`LTAP_JDBC_URL` 后，在有建 schema 权限的专用测试实例执行 `mvn -Dtest=IntegrationIT test`。集成测试使用随机 schema 并清除它。未设 `LTAP_WAREHOUSE` 时使用临时目录，指定对象存储时会留下测试对象，应使用独立测试前缀。实测证据见 [验收记录](../docs/features/ltap-p0/VERIFICATION.md)。
