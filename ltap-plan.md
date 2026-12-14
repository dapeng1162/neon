# 基于开源 Neon 的 LTAP 演进架构方案（Review 稿）

> **文档状态**：初稿（供架构 Review 讨论）  
> **参考基线**：
> - Databricks 博文：[*From monolith to Lakebase to LTAP: rethinking the database from storage up*](https://www.databricks.com/blog/lakebase-ltap-rethinking-database-storage)、[*Dispelling LTAP myths*](https://www.databricks.com/blog/dispelling-ltap-myths)
> - 论文参考：*Lakebase: Serverless Postgres over Open Lake Storage*（PVLDB 19(12), 2026）
> - 本地开源代码基线：**Neon** (`fa50421`) + **PostgreSQL `17.12`**
> - 关联详细解析文档：[`~/Downloads/ltap.html`](file:///Users/dapeng/Downloads/ltap.html)（不含任何论文实验评估数据）

---

## 一、背景与动机（为什么做、前因后果）

### 1.1 传统 HTAP 为什么不好？

参考 Databricks LTAP 博文的核心论述，传统 HTAP 方案普遍在“封闭、强耦合的单引擎或双副本同步”里硬拼 TP 与 AP，最终两头妥协：

1. **数据双份与脆弱的 ETL / CDC**：
   - 外部 CDC 链路（如 Debezium / `wal2delta`）往湖仓额外搬一份数据，带来高延迟、Schema 漂移、复制槽积压（如 Neon 本地 `logical_replication_monitor.c` 中 `.snap` 文件膨胀问题）以及双重存储/运维成本。
   - 数据库内部隐藏列存副本（双引擎 HTAP）格式封闭，外部 Spark / DuckDB / Trino / AI 引擎无法从存储层直读。
2. **TP / AP 资源争抢与弹性失衡**：
   - OLTP 追求稳定毫秒级延迟和可控并发；OLAP 伴随突发全表扫描、大聚合与 Shuffle。
   - 两者共享算力或存储节点时，重查询会拖垮 TP 尾延迟，且难以单独为分析负载做大尺度弹性扩缩。
3. **存储与引擎紧绑定**：
   - 行存擅长点查点改，列存擅长扫描聚合。缺乏统一的开放存储底座（Parquet / Iceberg / Delta）时，新引擎只能通过 SQL 接口拉数据，无法零拷贝直读对象存储。

### 1.2 两类 AP 需求的本质拆分

真实业务中的“AP”并不是同一类需求，如果用一套方案硬抗，必然顾此失彼：

| 类别 | 典型业务场景 | 核心诉求 | 容忍度与边界 |
| :--- | :--- | :--- | :--- |
| **第 1 类 AP** | **传统 TP 中的慢 SQL 加速**（报表查询、复杂过滤/聚合、业务事务内读） | **强一致性**、**事务可见性保证**（含自有写 Read-Your-Own-Writes）、**低延迟**、**性能稳定性** | 必须能看到最新已提交/本事务内的热数据，不能拖垮 TP |
| **第 2 类 AP** | **独立分析类业务**（BI、数仓探索、AI/ML 批量特征、跨表分析） | **彻底解决 ETL/CDC 痛点**、**支持 SI 快照隔离**；**负载变化极大，需要极强的弹性** | 无写事务要求，可容忍秒~分钟级数据新鲜度延迟，**最好与 TP 运行时零关联** |

### 1.3 现实前提：Neon 闭源后的自研演进约束

Databricks 收购并闭源了 Neon 的后续 LTAP 闭源实现。因此我们的架构设计必须立足于**当前本地开源最新版本 Neon（`fa50421`）+ PG `17.12`**：

- **保留开源 Neon 已验证的底座优势**：Compute/Safekeeper/PageServer 三层分离、`Key + LSN` 二维 LSM、2,048 页 Stripe 分片（`DEFAULT_STRIPE_SIZE = 2048`）、O(1) Branching、Compute LFC 与 Scale-to-Zero。
- **不盲目大改 PG 执行器/存储格式**：优先通过**存储层异步列存化 + 开放 Catalog（Iceberg V3）+ 轻量元数据协议**实现可渐进交付、易随 PG 升级的方案。

---

## 二、产品形态设计（三种形态，可自由组合）

所有组合**始终包含 TP（形态 1）**，按业务需要按需开启形态 2 和/或形态 3，**不需要的能力零运行时开销**。

| 产品形态 | 定位与解决的问题 | 核心组件 |
| :--- | :--- | :--- |
| **形态 1：纯 TP（Base）** | 原始 Neon 能力：解决 TP 弹性扩缩、Scale-to-Zero、O(1) Branching 与 AI Agent 多分支高频创建/销毁需求 | PG Compute（含 LFC）+ Safekeeper（WAL）+ PageServer（8KB 页 / `DeltaLayer` / `ImageLayer`）+ S3 |
| **形态 2：TP + 慢 SQL 加速** | 对应 `lakebase-ltap-rethinking-database-storage` 目标：同一份存储底座上为 TP 慢 SQL 提供列存加速，满足**强一致、事务可见性、低延迟、性能稳定** | 在形态 1 基础上增加：**Heap → Parquet 异步转码** + **慢 SQL 向量化扫描（读 Parquet 基线 + Overlay PageServer 少量热 L0 增量）** |
| **形态 3：TP + 解耦分析型 AP** | 解决 ETL/CDC 痛点与极强弹性需求：AP 侧**只读 Iceberg REST Catalog + 对象存储（S3）**，与 Lakebase **零运行时关联**，支持 SI | 在形态 1 基础上增加：**异步 Publisher** + **Iceberg V3（Parquet + Puffin DV）** + **Iceberg REST Catalog**（记录 `safe_csn` / `safe_commit_lsn`） |

### 自由组合矩阵

| 组合 | 适用客户/场景 | 需开启的模块 | 关键特征 |
| :--- | :--- | :--- | :--- |
| **1** | 纯 OLTP、SaaS 多租户、AI Agent 沙盒分支 | Neon 原始组件 | 最小复杂度，纯 8KB 页持久化 |
| **1 + 2** | 单库 TP 业务有重查询/慢 SQL，强一致低延迟 | + Heap→Parquet 转码 + Overlay 向量化读引擎 | **无需外部 Catalog 强依赖**（也可用内部精简目录），慢 SQL 读列存基线 + 热 L0 增量 |
| **1 + 3** | 业务要消除 ETL、把在线数据直接喂给 Spark/DuckDB/Trino/AI，且 AP 负载潮汐极强 | + Publisher + Iceberg V3 + REST Catalog | **AP 读零连 Lakebase**，弹性完全交给外部计算引擎；OLTP 存储仍可选维持 8KB 或复用 Parquet |
| **1 + 2 + 3** | 完整 LTAP 形态（**推荐终态架构**） | 全量开启 | **同一份 Parquet + Iceberg V3 DV 底座**同时服务第 1 类 AP（+Overlay）与第 2 类 AP（零关联直读），**零双份存储** |

---

## 三、总体技术架构（以 1 + 2 + 3 终态为例）

核心原则：**底层 Heap 数据只有一份（Parquet + Iceberg V3 Puffin Deletion Vector）**；**L0 保持 WAL Delta 不动**；**非 Heap（索引/CLOG/VM/FSM）保持 Neon 原生 8KB 页格式**。

```mermaid
flowchart TB
    subgraph TP["形态 1：TP 底座（始终包含）"]
        C["PG Compute (含 LFC)"] -->|"WAL (Commit-LSN / CSN)"| SK["Safekeepers (3副本)"]
        SK -->|"WAL 流"| PS["PageServer (InMemory → L0 WAL Delta)"]
        PS -->|"非 Heap: Index/CLOG/VM/FSM"| NH["原生 DeltaLayer / ImageLayer (8KB)"]
    end

    subgraph PUB["异步发布与优化（脱离 PageServer 内存）"]
        PW["Publisher Worker (微批 5–30s)<br/>• modified-blocks bitmap + GetPage@target_lsn<br/>• 解包 TOAST + 保留 _pg_* 隐藏列 (屏蔽 L0 重组)"]
        CW["Compactor Worker<br/>• 按 _pg_blkno 排序重写大 Parquet<br/>• 受三道水位线保护做物理 GC"]
    end

    subgraph STORE["统一开放存储与目录"]
        S3[("对象存储 S3<br/>Parquet + Iceberg V3 Puffin DV<br/>(+ 原生 L0/非Heap Layer)")]
        CAT["Iceberg REST Catalog<br/>• Snapshot / Schema / Retention<br/>• Summary: safe_csn / safe_commit_lsn"]
    end

    PS -->|"modified-blocks + GetPage@target_lsn"| PW
    PW -->|"Append Parquet + V3 DV"| S3
    PW -->|"原子 Commit Snapshot"| CAT
    S3 --> CW
    CW -->|"Rewrite Parquet Base"| S3
    CW -->|"更新 Snapshot + PageServer LayerMap"| CAT

    subgraph AP["双路径 AP 读"]
        AP1["形态 2：第 1 类 AP（TP 慢 SQL）<br/>向量化引擎 / PG 读节点<br/>• 基线(>95%): 直读 Parquet<br/>• 增量(<5%): Overlay PageServer L0<br/>• 强一致 / 事务可见 / 低延迟"]
        AP2["形态 3：第 2 类 AP（分析型业务）<br/>Spark / DuckDB / Trino<br/>• 只读 Catalog + S3（零连 Lakebase）<br/>• 从 global_snapshots 绑定统一 target_csn<br/>• 极强弹性 / 消除 ETL"]
    end

    CAT -.->|"基线元数据"| AP1
    S3 -.->|"直读 Parquet"| AP1
    PS -.->|"Overlay 热 L0 增量"| AP1

    CAT -->|"Snapshot & 水位线"| AP2
    S3 -->|"直读 Parquet + 应用 DV"| AP2
```

---

## 四、关键技术方案细节

### 4.1 存储分层双轨设计（`L0 → L1 → Image` 怎么演进）

| 层级 | 非 Heap（Index / VM / FSM / CLOG / AUX） | Heap 表（含 TOAST） |
| :--- | :--- | :--- |
| **`L0`** | 沿用 Neon `InMemoryLayer` → 256 MiB / 10min freeze 成无压缩 **L0 WAL Delta** | **同一批 L0 WAL Delta，不转 Parquet、不等 `COMMIT`**（避免写放大与撑爆 PageServer 内存） |
| **`L1`** | 沿用 Neon K-way merge-sort → 128 MiB **L1 `DeltaLayer`** | 由独立异步 **Publisher Worker** 按微批（5–30s）基于 **一致性页面快照 diff**（`modified-blocks bitmap` + `GetPage@target_lsn`，**直读含 `InMemoryLayer` 的逻辑页，不扫已落盘 L0**）→ 过滤 `≤ target_csn/L_safe` 已提交变更 → 解包 TOAST → 写小 **Append Parquet** + **Iceberg V3 Puffin DV** → 原子 Commit Snapshot |
| **`Image`** | 沿用 `walredo` → Zstd 压缩 8KB **`ImageLayer`** | 由后台 **Compactor Worker** 合并旧 Base + 增量 Parquet + DV，**严格按 `_pg_blkno` 排序**写出大 Parquet 文件（RowGroup 对齐 2,048 页 = 1 个 Stripe） |

> **Review 修订（为什么放弃“直接扫已落盘 L0 文件”）**：
> 1. **抽象错位**：`walingest.rs:796` 独立处理 `XLOG_XACT_*`（提交/回滚），长事务的 `UPDATE A` 与 `COMMIT` 天然跨不同 L0，按发布区间扫 L0 会丢变更；
> 2. **生命周期错位**：`compaction.rs:1840`（`compact_level0`）随时重组/合并 L0，L0 不受 Publisher 消费进度控制；
> 3. **延迟冲突**：Neon 默认 `checkpoint_timeout = 10 min`，依赖已落盘 L0 无法支撑 **5–30s 微批发布**。
>
> **正确抽象选型**：终态（`1 + 2 + 3`）统一采用 **抽象 A（一致性页面快照 diff）** —— 靠 `modified-blocks bitmap` 去重脏 `blkno`，对 `target_lsn` 调 `GetPage@target_lsn` 拿完整最终页（天然穿透 `InMemoryLayer`、免疫 L0 Compaction 与跨 L0 长事务）。若 P0 阶段完全不想碰 PageServer 接口，也可暂用 **抽象 B（独立消费 Safekeeper WAL / 逻辑复制流重组事务）** 并明确后续与统一底座的衔接。大事务仍按 `checkpoint_distance` 正常 freeze 释放 PageServer 内存，不撑爆 RAM。

### 4.2 Parquet Schema 设计（以 `public.docs(id INT4, code CHAR(8), payload BYTEA)` 为例）

目标：**OLAP 扫描零多余 I/O（列式投影跳过隐藏列）+ PageServer 冷读能字节级还原 8KB PG Heap 页**（应对 PG 17.12 `heapam.c` 中 `XLH_UPDATE_PREFIX_FROM_OLD` / `SUFFIX_FROM_OLD` 直接 `memcpy` 旧 Tuple 字节的约束）。

分为 **4 个逻辑域**：

1. **业务数据域（User Columns）**：`id: INT32`、`code: BYTE_ARRAY(UTF8)`、`payload: BYTE_ARRAY`（Publisher 阶段将 `pg_toast_*` chunks 解包为完整值，方便 OLAP 直接查询）。
2. **字节级保真域（`_pg_overflow` struct/map）**：正常可无损往返的行置 `NULL`（RLE/Bitmap 几乎占 0 字节）；仅兜底 18B `varatt_external` TOAST 指针、1B short varlena header、`NUMERIC` 尾零/NaN、自定义扩展类型。
3. **PG MVCC 与物理定位域（隐藏系统列，对普通分析视图隐藏）**：
   - `_pg_blkno: INT32`（**RowGroup 内排序键**，冷读单页只 hit 极少 Data Page）
   - `_pg_offnum: INT16`（Line Pointer 槽号）
   - `_pg_xmin` / `_pg_xmax` / `_pg_cid` / `_pg_infomask` / `_pg_infomask2` / `_pg_ctid_next_*` / `_pg_null_bitmap`
   - 若启用 `CSNLOG`，可附带轻量 `_pg_xmin_csn: INT64` 支持 RowGroup 时间裁剪。
4. **页面级 Sidecar 域（Parquet Footer Metadata 或伴生小文件）**：存放 `pd_lsn`、`pd_flags`（维护 `PD_ALL_VISIBLE` 不变量）、`pd_prune_xid` 及 `LP_REDIRECT` / `LP_DEAD` / `LP_UNUSED` 槽位数组。

**物理粒度与 Neon Shard Stripe 对齐**：
```text
8 KiB (PG Page)
  └── 128 pages    → Parquet DataPage 切片（靠 OffsetIndex 按 _pg_blkno 精准 Range GET）
        └── 2,048 pages  → 1 个 RowGroup（= 1 个 Neon DEFAULT_STRIPE_SIZE = 16 MiB 原始 / 3–6 MiB 压缩）
              └── 16,384 pages → 1 个 S3 Parquet 文件（128 MiB 原始 / 25–45 MiB 压缩）
```

### 4.3 事务可见性与 SI 隔离级别（两条路线对比）

对于第 2 类 AP，不需要逐行重跑 PG 的 `HeapTupleSatisfiesMVCC`；核心是引入 **单标量水位线**，让 SI 快照判定与 PageServer 刷脏顺序解耦：

$$\text{Visible}(row, read\_csn) \iff (\text{xmin\_csn} \le read\_csn) \;\land\; (\text{xmax\_csn} = \infty \lor \text{xmax\_csn} > read\_csn)$$

| 对比维度 | 路线 A：复用 `Commit-LSN` 作逻辑 CSN | 路线 B：前置实现 `CSNLOG`（参考 openGauss） |
| :--- | :--- | :--- |
| **PG 内核改动** | **极低 / 零侵入**（WAL 天然全局有序） | 需改事务提交路径、新增 `pg_csnlog` SLRU |
| **PageServer `Shard 0`** | 监听 `RM_XACT_ID` 自建 `xid → (status, commit_lsn)` | 直接把 `pg_csnlog` 当普通 SLRU 持久化 |
| **第 1 类 AP（L0 Overlay）** | 仍需配合 `SnapshotData(xmin,xmax,xip[])` 或映射表 | **极简**：单标量 `read_csn` 直接查 `pg_csnlog` |
| **第 2 类 AP（Iceberg 直读）** | Publisher 按统一切点 `target_lsn` 发布各表快照，写入 Catalog `global_snapshots` | Publisher 按统一切点 `target_csn` 发布各表快照，写入 Catalog `global_snapshots` |
| **GC 水位线** | 混合 `OldestXmin` + `LSN` | **全链路统一为 64-bit `CSN` 标量** |

> **Review 建议**：若团队希望**最快跑通 MVP 且低维护成本**，建议先走 **路线 A（`Commit-LSN`）**；若后续计划深度定制 PG 内核且第 1 类 AP 对极简 Overlay 性能要求极高，再演进到 **路线 B（`CSNLOG`）**。

#### 关键概念：无空洞水位线（`safe_csn` / `L_safe`）
并发提交时，可能出现“后拿到 `CSN=101` 的事务先落盘，而先拿到 `CSN=100` 的事务仍在传输/刷盘中”的短暂乱序，此时 `100` 就是**空洞（Hole）**。`safe_csn` 必须定义为**所有 `≤ safe_csn` 的事务均已确切落盘（`COMMITTED` 或 `ABORTED`）、无任何空洞的最大连续序号**（上述例子中只能停在 `99`，等 `100` 到齐后才推进到 `101`），防止 AP 在同一快照下漏读迟到事务，保证严格 SI 不可变性。

### 4.4 Catalog、双轨元信息与 DDL 契约

- **选用 Apache Iceberg V3 + REST Catalog（IRC）**（如 Polaris / Unity Catalog / 自研轻量 REST 服务 + 元数据库）：
  - **V3 Puffin Deletion Vector（DV）双用**：OLAP 引擎应用 DV 跳过死行读干净视图；PageServer 冷读还原 8KB 页面时**忽略 DV**，保留全部物理槽位。
- **跨表全局 SI（Review 修复：区分“水位线”与“全局切点快照”）**：
  - *原设计缺陷*：仅在单表 Snapshot Summary 记水位线并在读时取 `min(safe_csn)` **无法保证跨表 SI**（例如表 A 只有 `100/130` 快照、表 B 有 `100/110` 快照，`min=110` 时 `A@110` 并不存在，任一组合都会读到半个并发事务）。
  - *修复方案（零新增独立组件）*：**直接在已有的 `Iceberg REST Catalog` 后端元数据库中新增一张 `global_snapshots` 小表**（或复用 IRC Multi-table Commit）：
    ```sql
    global_snapshots (
      group_id         TEXT,         -- Database 或业务表组（Consistency Group）ID
      global_csn       BIGINT,       -- 统一发布切点 target_csn（或 target_commit_lsn）
      safe_commit_ts   TIMESTAMPTZ,  -- 便于每天 0 点 ODS 精确回溯并避开压哨事务
      table_snapshots  JSONB,        -- {"A": snap_id_A, "B": snap_id_B, ...}
      PRIMARY KEY (group_id, global_csn)
    )
    ```
  - *协作机制*：`Publisher Worker` 按 **Database / 表组** 每 15–30s 选定一个统一的 `target_csn`（≤ 所有相关表水位线），并发写完各表精确截止到 `target_csn` 的 Parquet/DV 后，在 Catalog 元数据库的**单一 ACID 事务**中原子写入 `global_snapshots`（无变更表直接沿用上一版 `snapshot_id`）。AP 查询规划时读一次该表绑定各表 `snapshot_id`，随后直连 S3 扫描。
  - *隔离与开销*：协调频率 `< 0.1 QPS`，**100% 不在 TP 写入和 AP 扫描热路径上**；任一表发布失败则整批不对外可见，AP 自动继续读上一版完整 `global_csn`。
  - *微批 Commit*：每 5–30s 或按阈值 commit 一次，避免 Iceberg Manifest/Metadata JSON 高频膨胀。
- **PageServer 双轨 `LayerMap`**：
  - 非 Heap `Key` 与 L0 Delta：保留原有 `(KeyRange, LsnRange) → LayerFile` + 文件尾 `DiskBtree`；
  - Heap `Key`：改为 `(relNode, stripe_id, lsn_range) → (ParquetFileID, RowGroupID)`，文件内查找直接复用 Parquet 自带 `min/max(_pg_blkno)` + `ColumnIndex` + `OffsetIndex`。
- **补齐表级 DDL 同步**：本地 Neon 源码 `pgxn/neon/neon_ddl_handler.c` 当前只同步 Role/DB DDL，**不同步表/列 DDL**。必须将建表/加列/改类型/TRUNCATE 写入元数据流并触发 Iceberg Schema Evolution。

### 4.5 DV、`VACUUM` 边界与统一 GC

- **物理删除必须同时越过三道水位线**：
  $$\text{xmax} < \text{OldestXmin/CSN} \;\land\; \text{超出 Iceberg expire\_snapshots} \;\land\; \text{超出 PageServer PITR / gc\_horizon}$$
- **S3 文件删除权统一收口**：禁止 PageServer GC 与 Iceberg `expire_snapshots` 各自盲删 S3 文件，必须取两者保留窗口的交集。
- **PG `VACUUM` 仍不可替代的部分**：
  1. 重写 Parquet 时**严禁改动存活行的 `(_pg_blkno, _pg_offnum)`（`ctid` 稳定）**，否则二级索引全废；
  2. 二级索引（B-tree/GIN/GiST）清理仍由 PG `VACUUM` 完成；
  3. FSM / VM（`PD_ALL_VISIBLE`）维护与 32-bit `xid` 防回卷（`VACUUM FREEZE`）仍由 PG 负责。

### 4.6 隔离级别边界提醒（SI vs SSI）

- **形态 2 / 形态 3 跨引擎读写默认保证 SI（Snapshot Isolation）**；
- 因为外部 AP 引擎绕过 PG 执行器，不会向 PG `predicate.c` 注册 `SIREAD` 谓词锁，若需要 AP 与 TP 之间的严格 `SERIALIZABLE`（SSI），需借助 PG 的 `DEFERRABLE` 安全快照机制。

---

## 五、基于当前开源基线（Neon `fa50421` + PG `17.12`）的关键改造点

| 模块 / 文件 | 当前开源状态 | 需做的改造 / 新增 |
| :--- | :--- | :--- |
| `pgxn/neon/file_cache.c` & `pagestore_smgr.c` | Compute LFC 按 1MB chunk 缓存 8KB 页；写路径先 WAL 后 LFC | 保持不变（服务形态 1 与 TP 热读）；形态 2 可视需要增加向量化读旁路路由 |
| `pgxn/neon/neon_ddl_handler.c` | 仅同步 Role/DB DDL | 扩展捕获表级 DDL（CREATE/ALTER/DROP/TRUNCATE）并推送至 Catalog / 元数据流 |
| `pageserver/` `storage_layer/` | 仅有 `InMemoryLayer`、`DeltaLayer`、`ImageLayer` | `LayerMap` 支持 Heap Stripe → `(ParquetFileID, RowGroupID)` 映射；冷读 `GetPage@LSN` 支持从 Parquet + Sidecar 重建 8KB 页（忽略 DV） |
| `pageserver/` `Shard 0` | 管理 SLRU（CLOG/MultiXact）、AUX、RelMap | 路线 A：维护 `xid → (status, commit_lsn)` 与 `L_safe`；路线 B：持久化 `pg_csnlog` 与 `safe_csn` |
| `pageserver/` `timeline.rs` `LsnLease` | `gc_info.leases` 仅在内存中（重启靠 deadline） | 持久化活跃租约至元数据，并与 Iceberg `expire_snapshots` 对齐 |
| **新增服务：Publisher Worker** | 无 | 独立进程/任务：通过 **`modified-blocks bitmap` + `GetPage@target_lsn`** 拉取一致性页 diff（不直接扫已落盘 L0）、过滤已提交事务、解包 TOAST、写出 Append Parquet + Iceberg V3 DV 并按表组微批 Commit `global_snapshots` |
| **`pageserver/` `modified-blocks bitmap`** | 论文 §6.3 提及，开源版暂无 | 按 `relNode` 轻量追踪 `(prev_lsn, target_lsn]` 脏 `blkno` 集合，供 Publisher 微批去重拉取一致性页（配合 `LsnLease` 保护历史页） |
| **新增服务：Compactor Worker** | 仅 8KB `ImageLayer` compaction | 增加 Heap Parquet 重排合并（按 `_pg_blkno` 排序、对齐 2,048 页 Stripe、受三道水位线保护做物理回收） |
| **新增组件：Iceberg REST Catalog** | 无 | 部署标准 IRC（如 Polaris / 自研），扩展 Snapshot Summary 水位线字段与多表对齐查询 |

---

## 六、分期演进路线建议（降低落地风险）

1. **P0（先交付 形态 1 + 形态 3 基础版，快速验证闭环）**
   - 保持 PageServer 原有 8KB 页格式不变（零影响 TP 稳定性）；
   - 实现 **路线 A（`Commit-LSN` + `L_safe`）** + 独立 **Publisher Worker** + **Iceberg V3 REST Catalog**；
   - 实现表级 DDL 同步与 Catalog 内 `global_snapshots` 统一协调切点发布（支持跨表全局 SI）；
   - *价值*：最短路径解决第 2 类 AP（零关联直读 S3、消除 ETL、极强弹性），**且完全不冒险改 PageServer `GetPage` 热路径**。

2. **P1（合入统一底座，交付 形态 1 + 2 + 3）**
   - 打通 **Parquet + Sidecar + `_pg_overflow` 字节级还原 8KB PG 页**（解决 `XLH_UPDATE_PREFIX_FROM_OLD` 校验）；
   - PageServer Heap `Image` 切换为 Parquet Base（消除双份存储），并实现统一 S3 GC 收口；
   - 在 Compute / 读节点接入**向量化扫描引擎**（读 Iceberg Parquet 基线 + Overlay PageServer L0 热增量），交付第 1 类 AP（TP 慢 SQL 强一致低延迟加速）。

3. **P2（深化优化，按需评估 `CSNLOG`）**
   - 根据 P1 实测中 L0 Overlay 的性能与维护痛点，决定是否改造 PG 内核落地 **路线 B（`CSNLOG`）**；
   - 补齐长事务/大事务 streaming staging 优化、RowGroup 级统计裁剪与 `SERIALIZABLE` Safe Snapshot 支持。

---

## 七、待 Review 确认的开放问题（Open Questions）

1. **第 1 期可见性路线选择**：优先 **路线 A（`Commit-LSN`，零侵入 PG）** 快速落地，还是直接立项 **路线 B（`CSNLOG`，改 PG 内核）**？
2. **形态 2（TP 慢 SQL 加速）的执行引擎选型**：是在 Compute 进程内嵌向量化算子（如 DuckDB/DataFusion/PG 扩展），还是部署独立的无状态向量化读节点？
3. **TOAST 大字段策略**：大 `BYTEA`/`TEXT` 在 Parquet 中是否统一全量解包内联（对 AP 最友好，但需评估写入放大），还是对超大 Blob 采用独立外置对象列？
4. **Iceberg Catalog 选型**：直接采用开源 **Apache Polaris / Unity Catalog**，还是自研轻量 REST Catalog 复用现有管控面元数据库？
5. **Consistency Group 划分与 0 点 ODS 策略**：哪些表需要划入同一个 `global_snapshots` 表组保证严格跨表 SI？高更新大表采用“源表长期 Tag”还是“源表短期 Tag（如 7 天）+ 闲时 Spark 异步物化 `ods.*_daily` 分区/SCD2 拉链表”？
6. **PG 增量更新压缩**：是否考虑在开启 LTAP 的表上关闭 `XLH_UPDATE_PREFIX_FROM_OLD` / `SUFFIX_FROM_OLD` 以换取更简单的列存还原逻辑（权衡 WAL 膨胀 vs 实现复杂度）？
