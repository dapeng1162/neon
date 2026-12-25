# 基于开源 Neon 的 LTAP 演进架构方案

> **文档状态**：演进定稿（CSNLOG 已落地，列存持久化推进中，Lakehouse//RT 方案已定型）
> **参考基线**：
> - Databricks 博文：[*From monolith to Lakebase to LTAP: rethinking the database from storage up*](https://www.databricks.com/blog/lakebase-ltap-rethinking-database-storage)、[*Dispelling LTAP myths*](https://www.databricks.com/blog/dispelling-ltap-myths)
> - 论文参考：*Lakebase: Serverless Postgres over Open Lake Storage*（PVLDB 19(12), 2026）
> - 本地代码基线：**Neon** + **PostgreSQL `17.5`（含 64 位 XID 与 CSNLOG 专用补丁栈 `series.csn`，见 [csnlog-task.md](csnlog-task.md) 与 [PG17 CSNLOG 说明](pg_patches/v17/README.md)）**
> - 关联详细解析文档：[`~/Downloads/ltap.html`](file:///Users/dapeng/Downloads/ltap.html)（不含任何论文实验评估数据）

---

## 一、背景与动机（为什么做、前因后果）

### 1.1 传统 HTAP 为什么不好？

参考 Databricks LTAP 博文的核心论述，传统 HTAP 方案普遍在“封闭、强耦合的单引擎或双副本同步”里硬拼 TP 与 AP，最终两头妥协：

1. **数据双份与脆弱的 ETL / CDC**：
   - 外部 CDC 链路（如 Debezium / `wal2delta`）往湖仓额外搬一份数据，带来高延迟、Schema 漂移、复制槽积压（如 Neon 本地 `pgxn/neon/logical_replication_monitor.c` 中 `.snap` 文件膨胀问题）以及双重存储/运维成本。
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
| **第 1 类 AP** | **强一致实时 AP / 慢 SQL 加速（Lakehouse//RT）**（实时报表、复杂过滤/聚合、业务实时只读查询） | **强一致性**、**事务可见性保证**、**低延迟**、**性能稳定** | 必须能看到最新已提交的热数据，且与 TP 主写节点隔离、不能拖垮 TP |
| **第 2 类 AP** | **独立分析类业务**（BI、数仓探索、AI/ML 批量特征、跨表分析） | **彻底解决 ETL/CDC 痛点**、**支持 SI 快照隔离**；**负载变化极大，需要极强的弹性** | 无写事务要求，可容忍秒~分钟级数据新鲜度延迟，**最好与 TP 运行时零关联** |

### 1.3 现实前提：基于开源 Neon + PG 17.5 演进约束

Databricks 收购并闭源了 Neon 的后续 LTAP 闭源实现。因此我们的架构设计立足于**当前本地 Neon + PG `17.5`（专用版 `series.csn`）**：

- **保留开源 Neon 已验证的底座优势**：Compute/Safekeeper/PageServer 三层分离、`Key + LSN` 二维 LSM、2,048 页 Stripe 分片（`DEFAULT_STRIPE_SIZE = 2048`）、O(1) Branching、Compute LFC 与 Scale-to-Zero。
- **不破坏 PG 17 原生内核执行器**：事务底座通过隔离构建的 PG 17.5 CSNLOG 补丁栈演进；列存分析与 Lakehouse//RT 分别通过**开放列存持久化（Iceberg V3）**与**专用只读 PG 17 Compute + 进程内 DuckDB 插件**实现，保持清晰边界与可维护性。

---

## 二、产品形态设计（三种形态，可自由组合）

所有组合**始终包含 TP（形态 1）**，按业务需要按需开启形态 2 和/或形态 3，**不需要的能力零运行时开销**。

| 产品形态 | 定位与解决的问题 | 核心组件 |
| :--- | :--- | :--- |
| **形态 1：纯 TP（Base）** | 原始 Neon + PG 17.5 CSNLOG 能力：解决 TP 弹性扩缩、Scale-to-Zero、O(1) Branching 与低成本安全快照 | PG 17.5 CSNLOG Compute（含 LFC）+ Safekeeper（WAL）+ PageServer（8KB 页 / `DeltaLayer` / `ImageLayer`）+ S3 |
| **形态 2：TP + Lakehouse//RT（强一致实时 AP）** | 对应 `lakebase-ltap-rethinking-database-storage` 中 Lakehouse//RT 目标：同一份列存底座上提供**强一致、事务可见、低延迟、高稳定**的实时分析加速 | 在列存持久化基础上增加：**专用只读 PG 17 Compute + 进程内 DuckDB 插件**（>95% 直读 S3 纯业务 Parquet + `Effective_DV`，<5% 由 PG 主线程读脏页并原生解包后 `UNION ALL`） |
| **形态 3：TP + 解耦分析型 AP** | 解决 ETL/CDC 痛点与极强弹性需求：AP 侧**只读 Iceberg REST Catalog + 对象存储（S3）**，与 Lakebase **零运行时关联**，支持跨表 SI | 在形态 1 基础上增加：**异步 Publisher** + **Iceberg V3（纯业务 Parquet + Puffin DV）** + **Iceberg REST Catalog**（记录 `safe_csn` 与 `global_snapshots`） |

### 自由组合矩阵

| 组合 | 适用客户/场景 | 需开启的模块 | 关键特征 |
| :--- | :--- | :--- | :--- |
| **1** | 纯 OLTP、SaaS 多租户、AI Agent 沙盒分支 | Neon + PG 17.5 CSNLOG | 最小复杂度，纯 8KB 页持久化 |
| **1 + 3** | 业务要消除 ETL、把在线数据直接喂给 Spark/DuckDB/Trino/AI，且 AP 负载潮汐极强 | + Publisher + Iceberg V3 + REST Catalog | **AP 读零连 Lakebase**，弹性完全交给外部计算引擎；纯业务列 Parquet 零污染 |
| **1 + 2** | 单库业务有重查询/实时报表，要求强一致低延迟且不拖垮 TP | + 列存持久化 + 伴生 RLE `blkno` 索引 + 专用只读 PG 17（DuckDB 插件） | 与 TP 主写物理隔离，基线直读 Parquet + `Effective_DV`，热增量原生读脏页合并 |
| **1 + 2 + 3** | 完整 LTAP 形态（**推荐终态架构**） | 全量开启 | **同一份纯业务 Parquet + Iceberg V3 DV + 伴生 RLE `blkno` 索引**同时服务 Lakehouse//RT 与独立分析引擎，**零 Schema 污染、按需消除双份存储** |

---

## 三、总体技术架构（以 1 + 2 + 3 终态为例）

核心原则：**开放列存本体保持 100% 纯业务列（Parquet + Iceberg V3 Puffin DV）**；**伴生 RLE `blkno → [start_pos, end_pos)` 索引**桥接行存页与列存行号；**L0 保持 WAL Delta 不动**；**非 Heap（索引/CLOG/CSNLOG/VM/FSM）保持 Neon 原生 8KB 页格式**。

```mermaid
flowchart TB
    subgraph TP["形态 1：TP 底座（始终包含）"]
        C["PG 17.5 CSNLOG Compute (主写 / 含 LFC)"] -->|"WAL (64-bit XID / CSN)"| SK["Safekeepers (3副本)"]
        SK -->|"WAL 流"| PS["PageServer (InMemory → L0 WAL Delta)<br/>• modified-blocks(relfilenode, from_lsn, to_lsn]<br/>• Storage Controller: csn_snapshot / csn_lookup"]
        PS -->|"非 Heap: Index/CLOG/CSNLOG/VM/FSM"| NH["原生 DeltaLayer / ImageLayer (8KB)"]
    end

    subgraph PUB["列存持久化与优化（脱离 TP 主写与 PageServer 内存）"]
        PW["Publisher Worker (微批 5–30s)<br/>• modified-blocks ∪ prev_pending_blknos<br/>• 经专用只读 PG17 pg_ltap_read_blocks 读脏页 + target_csn 目录差分 DDL<br/>• 按 blkno 升序写纯业务 Parquet + Puffin blkno Blob + V3 DV"]
        CW["Compactor & GC Worker<br/>• 按相邻 blkno 区间局部合并（挂靠下次发布提交）<br/>• 两阶段安全 GC（先 Dry-Run，后复核回收）"]
    end

    subgraph STORE["统一开放存储与目录"]
        S3[("对象存储 S3<br/>• 纯业务 Parquet + Iceberg V3 Puffin DV<br/>• Puffin 自定义 Blob: neon-pg-blkno-index-v1<br/>• (2C 按需) 页面字节保真 Sidecar")]
        CAT["独立高可用 PG + 无状态只读 REST Catalog<br/>• global_snapshots (base_lsn / pending_blknos / relfilenode)<br/>• publisher_leases (fencing) / snapshot_leases / tags / gc_tasks"]
    end

    PS -->|"modified-blocks + GetPage@target_lsn"| PW
    PW -->|"Append Parquet + Puffin DV & blkno Blob"| S3
    PW -->|"单一 ACID 事务提交 global_snapshots"| CAT
    S3 --> CW
    CW -->|"局部 Rewrite Parquet + 新 blkno Blob"| S3
    CW -->|"校验基线 / 登记待合入与 GC 状态"| CAT

    subgraph AP["双路径 AP 读"]
        AP1["形态 2：Lakehouse//RT（强一致实时 AP）<br/>专用只读 PG 17 Compute + 进程内 DuckDB 插件<br/>• 基线(>95%): DuckDB 多线程读 S3 Parquet + Effective_DV<br/>• 增量(<5%): PG 主线程读脏页(LFC/PageServer) + 原生 CSNLOG 解码<br/>• 强一致 / 物理隔离 TP / 原地兜底回退"]
        AP2["形态 3：第 2 类 AP（独立分析型业务）<br/>Spark / DuckDB / Trino<br/>• 只读 Catalog + S3（零连 Lakebase）<br/>• 纯业务列零隐藏列污染 / 绑定 global_snapshots<br/>• 极强弹性 / 消除 ETL"]
    end

    CAT -.->|"基线元数据 & pending_blknos"| AP1
    S3 -.->|"直读纯业务 Parquet + Puffin DV/blkno Blob"| AP1
    PS -.->|"modified-blocks + 脏页 GetPage@read_lsn"| AP1

    CAT -->|"Snapshot & 水位线"| AP2
    S3 -->|"直读纯业务 Parquet + 应用 DV"| AP2
```

---

## 四、关键技术方案细节

### 4.1 存储分层双轨设计（`L0 → L1 → Image` 怎么演进）

| 层级 | 非 Heap（Index / VM / FSM / CLOG / CSNLOG / AUX） | Heap 表（含 TOAST） |
| :--- | :--- | :--- |
| **`L0`** | 沿用 Neon `InMemoryLayer` → 256 MiB / 10min freeze 成无压缩 **L0 WAL Delta** | **同一批 L0 WAL Delta，不转 Parquet、不等 `COMMIT`**（避免写放大与撑爆 PageServer 内存） |
| **`L1`** | 沿用 Neon K-way merge-sort → 128 MiB **L1 `DeltaLayer`** | 由独立异步 **Publisher Worker** 按微批（5–30s）基于 **一致性页面快照 diff**（`modified-blocks(prev_lsn, target_lsn] ∪ prev_pending_blknos` + 经专用只读 PG 17 节点 `pg_ltap_read_blocks` 读脏页，**直读含 `InMemoryLayer` 的逻辑页，不扫已落盘 L0**）→ 复用 PG 17 原生 CSNLOG 可见性与 TOAST 解包并采集新 `pending_blknos` → **按 `blkno` 升序**写纯业务 **Append Parquet** + **Puffin `neon-pg-blkno-index-v1` Blob** → 查旧 Puffin 索引免扫描生成 **Iceberg V3 Puffin DV** → 单一 ACID 事务提交 `global_snapshots` |
| **`Image`** | 沿用 `walredo` → Zstd 压缩 8KB **`ImageLayer`** | 由后台 **Compactor Worker** 按相邻 `blkno` 区间 / Stripe 局部合并小文件与高删除率文件，**严格按 `blkno` 升序**写出大 Parquet（RowGroup 对齐 2,048 页 = 1 个 Stripe）并同步重建 Puffin `blkno` 索引 Blob，挂靠下一次增量发布原子切入 |

> **为什么放弃“直接扫已落盘 L0 文件”**：
> 1. **抽象错位**：`walingest.rs` 独立处理 `XLOG_XACT_*`（提交/回滚），长事务的 `UPDATE` 与 `COMMIT` 天然跨不同 L0，按发布区间扫 L0 会丢变更；
> 2. **生命周期错位**：`compaction.rs`（`compact_level0`）随时重组/合并 L0，L0 不受 Publisher 消费进度控制；
> 3. **延迟冲突**：Neon 默认 `checkpoint_timeout = 10 min`，依赖已落盘 L0 无法支撑 **5–30s 微批发布**。
>
> **正确抽象选型**：终态统一采用 **一致性页面快照 diff** —— 靠 `modified-blocks bitmap` 去重脏 `blkno`，对 `target_lsn` 调 `GetPage@target_lsn` 拿完整最终页（天然穿透 `InMemoryLayer`、免疫 L0 Compaction 与跨 L0 长事务）。早期小表闭环阶段（P0）可先通过 PG 17 CSNLOG 安全 SQL 快照验证端到端发布链路，再平滑切换到增量页级提取。

---

### 4.2 列存格式与伴生 RLE `blkno` 索引设计（方式 B：纯业务 Parquet + 伴生定位）

为兼顾**形态 3 开放湖表 Schema 100% 洁净**、**形态 2 DuckDB 原生 Deletion Vector 零隐藏列跳行**、**增量 Publisher 免扫旧文件写 DV**，以及**后续按需消除双份存储的页还原能力**，数据布局拆分为清晰的三层，**Parquet 本体不落任何 `_pg_*` 隐藏列**：

1. **Parquet 本体（100% 纯业务列，User Columns）**：
   - 以 `public.docs(id INT4, code CHAR(8), payload BYTEA)` 为例，仅存业务列 `id: INT32`、`code: BYTE_ARRAY(UTF8)`、`payload: BYTE_ARRAY`（Publisher 阶段解包 `pg_toast_*` 为完整值）。
   - **排序不变量**：Publisher 与 Compactor 写主基线 Parquet 时**强制按 `blkno` 升序落盘**，确保同一个 8KB 页的元组在 Parquet 行号 `_pos` 上连续（不因业务查询改成 Z-Order 打散 `blkno`；若有按业务列聚簇需求，由形态 3 下游另建衍生表）。
   - **对外体验**：Spark / Trino / 外部 DuckDB 直读时 `SELECT *` 与原 PG 表完全一致，零隐藏列污染与零额外列解码成本。

2. **伴生 RLE `blkno → [start_pos, end_pos)` 索引（核心桥梁）**：
   - 每个 Parquet `DataFile` 一写即不可变，伴生一份严格不可变的轻量索引：
     - **Header**：`(min_blkno, max_blkno, row_count)`，供文件级快速剪枝；
     - **Body**：delta + varint + Zstd 编码的 `(blkno, page_row_count)` 有序数组（`start_pos` 为前缀和，天然得到每页连续区间 `[start_pos, end_pos)`）。
   - **体积极小**：1 个 128 MiB（16,384 页）的 Parquet 文件，伴生索引压缩后仅 **~15–30 KiB（< 0.03%）**，极易常驻本地缓存。
   - **存放载体（已定案）**：作为自定义 Blob Type（`neon-pg-blkno-index-v1`，通过 `referenced-data-file` 绑定对应 Parquet 路径）写入 **Iceberg Puffin 文件**并登记在 Snapshot `statistics` 中——100% 遵循 Iceberg 规范，外部 Spark/Trino/DuckDB 按规范自动忽略未知 Blob 类型，且生命周期与 GC 可达性天然由 Iceberg 元数据统一覆盖。
   - **一石三鸟复用**：
     - **形态 2（Lakehouse//RT）**：将 PageServer 返回的 `dirty_blknos` 查索引瞬间翻译为行号区间，直接与原有 Iceberg V3 Puffin DV 做 Roaring Bitmap OR 生成 `Effective_DV`；
     - **形态 3 增量 Publisher**：直接查旧文件伴生索引算出脏页对应的旧行 `_pos` 区间，**免扫描旧 Parquet 文件直接合并生成新 Iceberg V3 Puffin DV**；
     - **单份存储页还原**：通过 `[start_pos, end_pos)` 定位纯业务 Parquet 对应行。

3. **页面字节保真 Sidecar（按需启用，仅当开启“消除双份存储、PageServer 冷读 Parquet 还原 8KB 页”时引入）**：
   - 应对 PG 17.5 `heapam.c` 中 `XLH_UPDATE_PREFIX_FROM_OLD` / `SUFFIX_FROM_OLD` 直接 `memcpy` 旧 Tuple 字节的约束；
   - 按需记录页面级元信息（`pd_lsn`、`pd_flags`、`pd_prune_xid`、页内 64 位 `xid_base`、`LP_REDIRECT`/`LP_DEAD`/`LP_UNUSED` 槽位数组）与行级 MVCC/`_pg_overflow`（18B `varatt_external` 指针、1B short varlena header、`NUMERIC` 尾零/NaN、自定义扩展类型），通过伴生索引对齐纯业务 Parquet 重建字节级一致的 8KB 页，**完全不改动 Parquet 本体 Schema**。

**物理粒度与 Neon Shard Stripe 对齐**：
```text
8 KiB (PG Page)
  └── 128 pages    → Parquet DataPage 切片
        └── 2,048 pages  → 1 个 RowGroup（= 1 个 Neon DEFAULT_STRIPE_SIZE = 16 MiB 原始 / 3–6 MiB 压缩）
              └── 16,384 pages → 1 个 S3 Parquet 文件（128 MiB 原始 / 25–45 MiB 压缩；伴生 blkno 索引 ~15–30 KiB）
```

---

### 4.3 事务可见性与 SI 隔离级别（已落地 PG 17.5 64 位 XID + CSNLOG）

为让形态 2 与形态 3 共用统一、低成本、无空洞的强一致快照语义，已率先在 Neon PG 17.5 专用版（[series.csn](pg_patches/v17/series.csn)）上完成 **64 位 XID 与持久 `pg_csnlog`** 底座（完整验收记录见 [csnlog-task.md](csnlog-task.md)）：

$$\text{Visible}(row, read\_csn) \iff (\text{xmin\_csn} \le read\_csn) \;\land\; (\text{xmax\_csn} = \infty \lor \text{xmax\_csn} > read\_csn)$$

- **64 位事务号与页基址**：逻辑 `TransactionId` 与 SQL `xid` 为无符号 64 位；Heap 页采用 **页内 64 位 `xid_base` + 元组 32 位短 XID**，保持 `ctid` 和 HOT 链完整，消除 32 位 XID 回卷与冻结压力。
- **非阻塞提交与无空洞水位（`safe_csn` / `published_csn`）**：
  - 使用 `COMMIT` / `COMMIT PREPARED` 的 WAL 记录结束 LSN 作为 8 字节 CSN 写入 `pg_csnlog`（事务树已提交子事务共用同一值，回滚子事务不写）；保留 PG 并行 WAL 插入和 Group Commit，不在刷盘路径引入全局大锁。
  - 并发提交可能产生短暂乱序空洞（例如 `CSN=101` 先落盘而 `CSN=100` 仍在途），`safe_csn` 定义为**所有 `≤ safe_csn` 的事务均已确切落盘（`COMMITTED` 或 `ABORTED`）、无任何空洞的最大连续前缀**；`published_csn` 进一步保证已经 Safekeeper 多数派持久化，杜绝 AP 漏读迟到事务。
- **双模式可见性与跨分片安全切点**：
  - **TP 模式（`csn_visibility=csn`）**：固定已提交水位与未完成例外集，保留读己之写（RYOW）、CommandId、子事务与回滚语义；内置 `verify` 差分模式可同原生 MVCC 双跑校验；
  - **AP 模式（`csn_read_safe=on`）**：只读事务按固定标量安全前缀 `pg_snapshot_csn()` 读取，不等待慢提交；支持跨会话快照导出/导入及并发 DDL（建索引/分离分区）安全等待；
  - **Storage Controller 跨分片接口**（[storage_controller/src/http.rs](storage_controller/src/http.rs#L2681-L2696)）：提供 `csn_snapshot`（跨所有活动分片取共同覆盖的实际提交结束位置并下发 `LsnLease` 保护历史页）与 `csn_lookup`（按确切 `csn` 批量解析 `xids[] → csns[]`）。

---

### 4.4 Catalog、跨表全局 SI 与 DDL 契约

- **选用 Apache Iceberg V3 + 独立高可用 PostgreSQL + 无状态轻量 REST 服务（已定案）**：
  - 后端元数据库采用独立高可用 PG（独立故障域，开启跨 AZ 同步流复制 `synchronous_commit = on` 保证切主 RPO = 0；SQLite 仅保留作本地单测），前端无状态只读 REST 服务多副本部署并支持 TLS / Token 鉴权；
  - **V3 Puffin 文件双用**：承载 V3 Deletion Vector（DV）与 `neon-pg-blkno-index-v1` 伴生索引 Blob；开放分析引擎应用 DV 跳过死行并自动忽略未知 Blob，形态 2 运行时合成 `Effective_DV`。
- **跨表全局 SI（`global_snapshots` 与单一 ACID 提交）**：
  - 单表各自提交并在读时取 `min(safe_csn)` 会撕裂跨表事务（某表在目标水位可能无对应快照）。
  - 在独立 PG Catalog 元数据库中维护 `global_snapshots`、`table_versions`、`snapshot_tables`、`group_heads`、`publisher_leases`（单调递增 `fencing_token` 防脑裂）、`snapshot_leases`、`snapshot_tags`、`publish_attempts`、`compaction_tasks` 与 `gc_tasks`：
    - 每个全局切点绑定 `(group_id, global_csn)`（无损 64-bit LSN）与 `base_lsn`（以及发布时间 `publish_ts`），严格维持 `(group_id, global_csn)` 唯一不可变契约（局部 Compaction 挂靠下次增量发布一并提交，不引入 `physical_rev`）；
    - 每表版本记录 `relfilenode`、`snapshot_id`、`metadata_location`、`schema_version` 与压缩 Roaring Bitmap 格式的 **`pending_blknos`**（该切点下仍含未决事务的少数脏块集合，供下轮增量 Publisher 与形态 2 Lakehouse//RT 共用）。
  - `Publisher Worker` 按表组每 5–30s 选定统一 `target_csn`（≤ 持久安全水位），写完 S3 不可变对象后，在元数据库**单一 ACID 事务**中校验租约与 `fencing_token` 原子提交整组指针。AP 绑定一次切点后按不可变 namespace 直读 S3，协调频率 `< 0.1 QPS`，100% 不在 TP 写入和 AP 扫描热路径上。
- **表级 DDL 同步（已定案：`target_csn` 目录快照差分，零侵入 TP）**：
  - **不改动 TP 主写路径与 `pgxn/neon/neon_ddl_handler.c`**，也不安装 TP 侧 DDL 触发器；
  - Publisher 在专用只读 PG 17 节点锁定 `target_csn` 后直接读取该切点下的 `pg_catalog`（`pg_class`、`pg_attribute`、`pg_namespace`、`pg_inherits`），按 `(reloid, relfilenode, attnum, atttypid, atttypmod, atthasmissing/attmissingval)` 做确定性差分：
    - `CREATE / DROP / RENAME TABLE` 按 `reloid` 跟踪；
    - `TRUNCATE / VACUUM FULL / 改列类型重写` 通过 `relfilenode` 变化自动触发新全量基线；
    - `ADD / DROP / RENAME COLUMN` 按 `attnum` 精确区分（绝不复用已删列 Field ID），PG 17 快速 `ADD COLUMN DEFAULT`（`attmissingval`）直接映射为 Iceberg V3 `initial-default`，旧 Parquet 无需重写；未识别对象或不支持类型整批 Fail-Closed，历史快照始终完整可读。

---

### 4.5 形态 2（Lakehouse//RT）实现策略

形态 2 的目标是在 PG 生态内提供**强一致、低延迟、算力与故障域隔离 TP** 的实时分析加速，核心采用 **「专用只读 PG 17 Compute + 进程内 DuckDB 插件」** + **「块级掩码覆盖（Block-Level Overlay via `Effective_DV`）」**。

#### 1. 计算拓扑：为什么是“专用只读 PG 17 Compute + 进程内 DuckDB 插件”？
- **严禁将 DuckDB 嵌在 TP 主写节点进程内**（避免算力/内存争抢或 C++ 异常/OOM 引发主库 Crash Recovery）；而是部署**独立、可弹性扩缩的专用只读 PG 17 CSNLOG Compute 节点**加载 DuckDB 插件，在物理上彻底隔离 TP 故障域与算力。
- **相比脱离 PG 自建独立 `pgwire` DuckDB 服务的决定性优势**：
  1. **100% 复用已验收的 PG 17 专用版 MVCC 与解码代码**：无需在外部重写并长期维护 64 位 `xid_base` 堆页解析、CSNLOG 可见性、MultiXact、Subxact、`attmissingval` 快速加列默认值与 TOAST 解包；增量脏页直接调 PG 原生 `ReadBuffer`（命中本地 LFC/PageServer）+ `HeapTupleSatisfiesVisibility` + `heap_deform_tuple` + `detoast`；
  2. **100% 原生 PG 生态零偏差**：原生 `pgwire`（Extended Query / 二进制绑定 / 游标 / Type OID）、`pg_catalog`、ACL/RLS、视图、分区裁剪（含 `DETACH` 快照一致性）与静态读节点 `LsnLease` 自动续租开箱即用；
  3. **节点内零开销原地兜底**：不支持的语法/类型、写事务、`relfilenode` 变更或脏块熔断直接在本节点退回 PG 原生执行器；
  4. **天然化解 `pg_duckdb` 的单线程堆扫描瓶颈**：>95% 基线 Parquet 由 DuckDB 多线程并发直读，受 PG 非线程安全限制的 PG 主线程仅需扫描 <5% 的增量脏页。

#### 2. 强一致 Overlay 数据面协议（块级掩码 + `Effective_DV`）

单条只读查询在专用只读 PG 17 Compute 内的完整执行链路如下：

1. **锁定一致切点**：
   - 事务以 `REPEATABLE READ READ ONLY` + `csn_read_safe = on` 启动，拿到精确标量切点 `read_csn = pg_snapshot_csn()`（由 `LsnLease` 保护该切点历史页不被 GC/压缩回收）。
2. **元数据校验与双级门禁（`planner_hook` / `CustomScan`）**：
   - 从 PG 按 `read_csn` 锁定的 `Relation` 取得权威 `relfilenode`、`TupleDesc` 和 `nblocks`；读取 Catalog 中该表最新基线快照 `S_base`（含 `base_lsn`、`base_relfilenode`、`base_pending_blknos`、`parquet_files`、`dv_files` 与 Puffin `blkno` 索引位置）。
   - **正确性白名单门禁**：若存在本地未提交写、临时表、行锁（`FOR UPDATE`）、易变/自定义 UDF、不支持的类型/Collation（如带 `NaN` 或超 38 位 `NUMERIC`）、或 `relfilenode != base_relfilenode`（刚发生 `TRUNCATE`/`VACUUM FULL`/重写）→ **原地回退 PG 原生执行器**。
   - **代价门禁**：仅当 PG 原生计划包含大表扫描（`SeqScan` / 大范围 `BitmapHeapScan`）或总估算代价超阈值时才生成 DuckDB `CustomScan` 路径，防止把毫秒级 B-tree 点查劣化为列存扫描；提供 `SET ltap.rt_mode = auto | force | off` 开关。
3. **获取脏块位图（用 `pending_blknos` 精准堵死“未提交转提交”与长事务放大）**：
   - **关键边界**：若事务 T1 在 `LSN=100` 写了块 P，基线 `S_base` 在 `base_csn=150` 发布（当时 T1 未提交，故 `S_base` 不含 T1 行），T1 在 `LSN=200` 提交；`(150, 200]` 间块 P 无新 Heap WAL，仅查 `(base_lsn, read_lsn]` 的 Heap 脏块会漏读 T1；而若用全局最早活跃事务 LSN 拉宽区间，单个超长 `idle in transaction` 会拖垮全库热表。
   - **严密解法**：Publisher 在 `base_csn` 经 `pg_ltap_read_blocks` 读脏页时，已顺带把仍含未决事务（`xmin` 或有效更新 `xmax` / MultiXact 更新成员未提交且未回滚）的少数具体页记入表级 **`base_pending_blknos`**；形态 2 只需向 PageServer 请求 `(base_lsn, read_lsn]` 的 `modified-blocks` 位图并与之求并：
     $$\text{dirty\_blknos} = \text{modified\_blocks}(\text{base\_lsn}, \text{read\_lsn}] \;\cup\; \text{base\_pending\_blknos}$$
     既 100% 封堵未提交转提交漏行，又让 2 小时未提交长事务仅影响其触碰过的少数块，同时 PageServer 无需跟踪事务生命周期。
   - **脏块比例熔断**：若 `|dirty_blknos| / nblocks` 超阈值（如 `> 30%`，刚发生整表批量 `UPDATE`），原地回退 PG 原生执行器，防止拉页放大拖慢尾延迟。
4. **合成 `Effective_DV` 喂给 DuckDB 原生 `MultiFileReader` / `ParquetReader`**：
   - 遍历基线活跃 Parquet 文件 `F`：
     - 若 `dirty_blknos ∩ [F.min_blkno, F.max_blkno] == ∅` 且 `F.max_blkno < nblocks`，**跳过读取 `F` 的伴生索引**，直接沿用原 Iceberg V3 Puffin DV；
     - 若命中脏块或被截断尾部块，读几十 KB 的伴生 RLE 索引，将命中的 `blkno`（及 `blkno >= nblocks`）翻译为连续行号区间 `[start_pos, end_pos)`，在内存中与原 Iceberg V3 Puffin DV 做一次 Roaring Bitmap OR：
       $$\text{Effective\_DV}(F) = \text{Iceberg\_V3\_DV}(F) \;\cup\; \text{BlkIdx}(F).\text{range\_union}(\text{dirty\_blknos} \cup [\text{nblocks}, \infty))$$
     - 将 `Effective_DV(F)` 直接作为 DuckDB `MultiFileReader` 的原生 **`deletion_filter`** 传给 `ParquetReader` 在解码前跳行。
5. **双路 `UNION ALL` 向量化执行**：
   - **基线路（>95%）**：DuckDB 内部多线程直读 S3 纯业务列 Parquet + `Effective_DV` 跳行；
   - **增量路（<5%）**：**仅在 PG 主线程**对 `dirty_blknos` 调用 Neon `smgrprefetch`（异步管道预取）+ `ReadBuffer`（直接命中本节点 `shared_buffers`/LFC 或精确 `@read_lsn` 读 PageServer）+ PG 17 原生 CSNLOG 可见性判定 & TOAST 解包，批量填入 DuckDB `DataChunk`；
   - 两路直接 **`UNION ALL`**（不依赖主键、支持无主键重复行、不怕 `UPDATE` 改主键或跨页迁 `ctid`、零 Hash Anti-Join 去重），由 DuckDB 多线程完成 Filter / Join / Agg / Sort / Window，经 `CustomScan` 流式输出。

#### 3. 进程内运行的 3 项必配工程护栏
虽然已通过独立只读 PG 节点隔离了 TP，但在只读 PG 节点内部仍需防范 PG 多进程模型与 DuckDB 多线程内存引擎的冲突：

1. **共享内存并发总闸与按槽硬配额**：在 PG 共享内存维护固定并发槽位上限 $K$（例如 16 核节点限制并发重查询槽位 $K=4$，超限排队或原地回退），进入槽位的 DuckDB 实例强制配置 `memory_limit = 可用内存 / K`、`threads = 总核数 / K` 并开启本地 NVMe `temp_directory` 溢写，防止多连接 OOM 引发该只读节点 postmaster 重启打断同节点其他 AP 连接。
2. **跨进程共享本地只读文件缓存**：由于各 PG backend 进程内的 DuckDB 内存缓存互不共享，在本地 NVMe 目录建立不可变 Parquet 块与伴生 `blkno` 索引的**跨进程共享只读文件缓存**，借助 Linux OS Page Cache 让所有 PG backend 共享热点列存数据，避免重复回源 S3。
3. **严格的线程与异常隔离边界**：
   - 所有 PG 内核 API（`ReadBuffer`、`HeapTupleSatisfiesVisibility`、`detoast`、`palloc`、`MemoryContext`）**严格限定在 PG 主线程调用**，绝对禁止从 DuckDB worker 线程回调 PG；
   - 所有 C++ ↔ C 边界必须双向封装 `try/catch` 与 `PG_TRY/PG_CATCH`，防止 C++ 异常穿透 PG `siglongjmp` 或 `ereport(ERROR)` 绕过 C++ 析构。

#### 4. 同切点差分验收（`verify` 模式）
沿用 PG 17 CSNLOG 验收中验证有效的差分思路：借助 `csn_read_safe = on` 在**严格相同的 `read_csn`** 下，分别执行 PG 原生执行器与 DuckDB Overlay 插件，对返回行多重集做自动化差分比对，覆盖并发写、提交空洞、长事务、TOAST、`VACUUM`、`TRUNCATE`、`ADD COLUMN` 等边界，杜绝静默数据错误。

---

### 4.6 分层保留、两阶段安全 GC 与 `VACUUM` 边界

- **分层稀疏保留与双轨读保护**：全量微批/小时级/日级 ODS 分层稀疏保留；切点逻辑过期后进入**删除宽限期**自动兜底普通第三方 AP 与常规 RT 查询，超长查询与长期 ODS 通过可续期 **`Snapshot Lease` / `Tag`** 声明强保护（同时覆盖形态 3 与形态 2 活跃基线读者）。
- **两阶段安全 GC（先 Dry-Run 预演，再开放物理删除）**：
  - 由统一 GC 服务独占 Iceberg S3 仓库前缀的删除权，按 **逻辑过期 → 固定 GC Epoch → 全根可达性标记（含共享 Puffin 内 V3 DV 与 `neon-pg-blkno-index-v1` Blob）→ 事务登记待删与写者/租约互斥 → 宽限期后复核物理删除** 五步执行；
  - 2B 阶段 PageServer 8KB 层与 Iceberg S3 仓库物理独立、各自 GC；未来进入 2C 单份存储融合阶段后，将 PageServer `gc_horizon` / PITR 水位接入同一保护根集合，物理删除必须同时越过三道水位线：
    $$\text{xmax\_csn} < \text{OldestCSN} \;\land\; \text{超出 Iceberg 保留与租约} \;\land\; \text{超出 PageServer PITR / gc\_horizon}$$
- **PG `VACUUM` 仍不可替代的部分**：
  1. 2C 启用单份存储页还原时，重写 Parquet 与 Sidecar **严禁改动存活行的 `(blkno, offnum)`（`ctid` 稳定）**，否则二级索引全废；
  2. 二级索引（B-tree/GIN/GiST）清理与 FSM / VM（`PD_ALL_VISIBLE`）维护仍由 PG `VACUUM` 负责。

### 4.7 隔离级别边界提醒（SI vs SSI）

- **形态 2 / 形态 3 跨引擎读写默认保证 SI（Snapshot Isolation）**；
- 形态 3 外部 AP 引擎绕过 PG 执行器，不向 PG `predicate.c` 注册 `SIREAD` 谓词锁；形态 2 只读快照采用无空洞 `safe_csn` 提供严格 SI（PG 17 专用版中 `SERIALIZABLE` 跨越提交空洞会返回 `40001` 重试，只读 `SERIALIZABLE DEFERRABLE` 安全读取不受支持）。

---

## 五、基于当前基线（Neon + PG `17.5` CSNLOG）的关键改造点

| 模块 / 文件 | 当前状态 | 需做的改造 / 新增 |
| :--- | :--- | :--- |
| **PG `17.5` 专用版（`pg_patches/v17/series.csn`）** | **已完成并验收**（64-bit XID、页基址、持久 `pg_csnlog`、`safe_csn`/`published_csn`、`csn_read_safe=on`） | 保持稳定作为 LTAP 统一事务底座；后续按需做性能优化 |
| **`storage_controller/` `csn_snapshot` & `csn_lookup`** | **已完成并验收**（跨分片一致切点、`LsnLease` 保护与批量 CSN 查询） | 供 Publisher 与 Lakehouse//RT 复用 |
| **`pgxn/neon/file_cache.c` & `pagestore_smgr.c`** | Compute LFC 按 1MB chunk 缓存 8KB 页；支持静态读节点 `LsnLease` 续租 | TP 路径保持不变；专用只读 PG 节点供 DuckDB 插件在主线程按精确 `read_lsn` 批量预取与读取脏页 |
| **`pgxn/neon/neon_ddl_handler.c`** | 仅同步 Role/DB DDL | **保持不变**（表级 DDL 由只读 PG 17 在 `target_csn` 做目录快照差分，零侵入 TP 写入路径） |
| **`pageserver/` `modified-blocks`（Rust）** | 开源版暂无 | 按 `relfilenode` 轻量追踪 `(from_lsn, to_lsn]` 脏 `blkno` 集合（返回 Roaring Bitmap）与 `nblocks@lsn`，无需追踪事务生命周期 |
| **新增扩展：`pgxn/ltap_reader`（C，专用只读 PG 17）** | 无 | 实现 `pg_ltap_read_blocks`，复用 PG 17 原生 `smgrprefetch` / `ReadBuffer` / 64-bit `xid_base` / CSNLOG / TOAST 流式输出脏块可见行与表级 `pending_blknos` |
| **Publisher + 独立高可用 PG Catalog（Java 17 `ltap/`）** | P0 小表全量闭环推进中（见 [ltap-p0/DESIGN.md](docs/features/ltap-p0/DESIGN.md)） | 演进为独立高可用 PG Catalog（含 Fencing、`base_lsn`、`pending_blknos`、`relfilenode`、`Snapshot Lease`/Tag、TLS/Token 鉴权）与增量页级 Publisher（按 `blkno` 升序流式写纯业务 Parquet + Puffin `neon-pg-blkno-index-v1` Blob + V3 DV，补齐生产核心数据类型） |
| **Compactor + 两阶段安全 GC（Java 17 `ltap/`）** | 仅 P0 达到 32 快照整表覆盖、无 GC | 演进为按相邻 `blkno` 区间局部合并（挂靠下次发布原子切入）与两阶段安全 GC（含共享 Puffin 保护，先 Dry-Run 预演验收再授权物理删除） |
| **`pageserver/` `storage_layer/`（单份存储按需阶段）** | 仅有 `InMemoryLayer`、`DeltaLayer`、`ImageLayer` | `LayerMap` 支持 Heap Stripe → Parquet + 伴生索引 + 页面保真 Sidecar 映射，冷读 `GetPage@LSN` 重建 8KB 页（忽略 DV） |
| **新增扩展：专用只读 PG 17 DuckDB 插件（Lakehouse//RT）** | 无 | 实现 `planner_hook`/`CustomScan`、双级门禁与原地回退、伴生索引转 `Effective_DV` 注入 DuckDB `MultiFileReader`、PG 主线程脏页解码 `DataChunk`、共享内存并发槽位 + 本地共享只读缓存、同 `read_csn` `verify` 差分模式 |

---

## 六、分阶段实施路线

严格按照 **「1. CSNLOG → 2. 列存持久化 → 3. Lakehouse//RT」** 的顺序推进，每阶段独立可验收、风险隔离：

### 第一阶段：CSNLOG 与 64 位 XID 事务底座（已完成）
- **目标**：建立单写多读、持久提交序列、非阻塞并发提交与跨分片低成本一致安全快照能力。
- **交付内容**：
  - PG `17.5` 隔离补丁栈 `series.csn`（64 位 XID、堆页 64 位 `xid_base` + 32 位短 XID、`pg_csnlog`、`safe_csn`/`published_csn`、`csn_read_safe=on`、`verify` 差分验证与并发 DDL 快照保护）；
  - Storage Controller `csn_snapshot` / `csn_lookup` 跨分片安全切点接口与静态计算节点 `LsnLease` 续租；
  - 详细交付与验收记录见 [csnlog-task.md](csnlog-task.md) 与 [pg_patches/v17/README.md](pg_patches/v17/README.md)。

### 第二阶段：列存持久化（形态 1 + 形态 3，开放列存底座）
- **2A · 基础闭环（P0，当前进行中）**：
  - 保持 PageServer 原有 8KB 格式与 `GetPage` 热路径不变（零影响 TP 稳定性）；
  - 基于已落地的 PG 17.5 CSNLOG 安全快照，落地独立 Publisher、纯业务列 Iceberg V3（Parquet + Puffin DV）、表级 DDL 同步、`global_snapshots` 原子切点与只读 REST 服务，跑通第 2 类 AP 零关联直读 S3（详见 [docs/features/ltap-p0/DESIGN.md](docs/features/ltap-p0/DESIGN.md)）。
- **2B · 增量发布、伴生 `blkno` 索引与生产闭环（按 `M1 → M2 → M3 → M4 → M5` 推进，详见 [第二阶段设计草案](next-step-draft.md)）**：
  - **M1**：在 PageServer 实现按 `relfilenode` 的 `modified-blocks` 位图接口，并在专用只读 PG 17 节点实现 `pg_ltap_read_blocks`（流式读脏块并精确输出表级 `pending_blknos`）；
  - **M2**：Catalog 迁移至独立高可用 PostgreSQL + 无状态只读 REST（含 Fencing、`base_lsn` / `pending_blknos` / `relfilenode`、租约/Tag 与 TLS/Token 鉴权）；
  - **M3**：增量页级 Publisher（按 `blkno` 升序流式写纯业务 Parquet + Puffin `neon-pg-blkno-index-v1` Blob、免扫描生成 Iceberg V3 DV、`target_csn` 目录差分 DDL、补齐生产核心数据类型与大字段 TOAST 流式上限防护；**M1 + M3 跑通后可并行启动第三阶段 Lakehouse//RT 原型验证**）；
  - **M4**：按相邻 `blkno` 区间局部 Compaction（按 `blkno` 升序合并并重建 Puffin 索引，挂靠下次发布原子提交）；
  - **M5**：分层稀疏保留 + 宽限期 / `Snapshot Lease` / `Tag` + 两阶段安全 GC（先 Dry-Run 预演验收再授权物理删除），至此完成 **TP（形态 1）+ 第 2 类 AP（形态 3）** 生产闭环。
- **2C · 单份存储融合（按需演进）**：
  - 补齐页面字节保真 Sidecar 与 PageServer 冷读还原 8KB PG 页能力，将 PageServer Heap `ImageLayer` 切换至共享 Parquet 底座，并把 PageServer `gc_horizon` / PITR 接入统一两阶段 GC，消除双份存储。

### 第三阶段：Lakehouse//RT（形态 2，强一致实时 AP）
- **目标**：复现 Lakehouse//RT 能力，在 PG 生态内提供与 TP 物理隔离、强一致、低延迟的实时分析加速。
- **交付内容**：
  - 构建**专用只读 PG 17.5 Compute + 进程内 DuckDB 插件**（`planner_hook` + `CustomScan`）；
  - 接入第二阶段产出的纯业务 Parquet + Puffin `neon-pg-blkno-index-v1` Blob + PageServer `modified-blocks`（复用 `base_lsn` 与 `pending_blknos`），运行时合成 `Effective_DV` 注入 DuckDB 原生 `MultiFileReader` / `deletion_filter`；
  - 实现 PG 主线程按 `dirty_blknos` 预取/读取脏页 + 原生 PG 17 CSNLOG 可见性与 TOAST 解包 → `DataChunk`，与基线流 `UNION ALL` 向量化执行；
  - 落地双级路由门禁（正确性白名单 + 代价阈值）、脏块比例熔断与节点内原地回退 PG 原生执行器；
  - 补齐进程内三项护栏（共享内存并发槽位与每槽硬配额、本地 NVMe 跨进程共享只读 Parquet/索引文件缓存、严格线程与 C++/PG 异常边界）；
  - 落地同 `read_csn` 下原生 PG vs DuckDB Overlay 的 `verify` 自动化差分回归与性能对照验收。

---

## 七、待 Review 确认的开放问题（Open Questions）

> **已定案项**：
> - 事务可见性：**PG 17.5 64 位 XID + CSNLOG**（已落地）；
> - 增量取数与行定位：**PageServer `modified-blocks` + 表级 `pending_blknos` + 专用只读 PG 17 `pg_ltap_read_blocks`**，按 `blkno` 升序写 **100% 纯业务 Parquet** + **Iceberg Puffin 自定义 Blob（`neon-pg-blkno-index-v1`）**；
> - DDL 同步：**专用只读 PG 17 在 `target_csn` 目录快照差分**（零侵入 TP）；
> - Catalog 架构：**独立高可用 PostgreSQL（同步流复制 RPO = 0）+ 无状态轻量只读 REST 服务**；
> - Compaction & GC：**按 `blkno` 升序局部合并（挂靠下次发布提交）** + **分层稀疏保留 / 宽限期 / `Snapshot Lease` / 两阶段安全 GC（先 Dry-Run）**；
> - TOAST 处理：**PG 17 原生流式解包 + 逐 RowGroup 落盘 + 单值/单批内存硬上限**；
> - 形态 2 执行引擎：**专用只读 PG 17 Compute + 进程内 DuckDB 插件**；
> - 技术栈与实施顺序：**Rust（PageServer）+ C/C++（PG 扩展/DuckDB 插件）+ Java 17（`ltap/`）**，按 `M1 → M2 → M3 → M4 → M5` 推进。

剩余待确认问题：
1. **无界 `NUMERIC` 默认策略与声明式分区表首期排期**：无界 `NUMERIC` / `NaN` 在 M3 默认采用“映射为 `STRING`”还是“Fail-Closed 报错”？声明式分区表（`relkind = 'p'`）是在 M3 同步纳入还是排在 M3.5？
2. **Consistency Group 划分与 0 点 ODS 自然时间语义**：哪些表划入同一个 `global_snapshots` 表组？日切 ODS 是否允许用 `publish_ts` 近似，还是需在 `global_snapshots` 补充来自 WAL COMMIT 的真实 `safe_commit_ts`？
3. **外部 AP 引擎的 S3 权限模式**：生产环境下外部 Spark/Trino/DuckDB 直连 S3 是按前缀授权只读 IAM Role，还是要求 REST Catalog 在 M2 提供 S3 STS Credential Vending？
4. **单份存储与 PG 增量更新压缩取舍（2C 阶段）**：开启单份存储冷读还原时，是否在开启 LTAP 的表上关闭 `XLH_UPDATE_PREFIX_FROM_OLD` / `SUFFIX_FROM_OLD` 以大幅简化字节级页面保真 Sidecar（权衡 WAL 膨胀 vs 实现复杂度）？
