# 验证矩阵

2026-12-15 编码前。基线 11dba109，v1 规划审查由 plan_review 独立通过。规划证据见 RESEARCH。未将历史测试作为当前实现验收。

| ID | 目标 | 方法及判据 | 状态 |
| --- | --- | --- | --- |
| V1 | T01 / AC-1 | PG17 标准和专用断言构建。真实主键、FULL 和无旧元组 DELETE，旧代码长度断言可失败，修复后实际长度符合 WAL 且输出正确。 | 通过 |
| V2 | T02 / AC-2 | 在专用集群取消 CONCURRENTLY 后安排 RR、FINALIZE 和子表排他锁交错，旧版 40P01，修复后均成功。验证改名替换、取消、AP 晚访问、计划、导入链和正常分离。 | 通过 |
| V3 | T04 / AC-3 | 验证 PG16 解码分支与基线逐字相同，compute_tools、非专用补丁清单无差异。 | 通过 |
| V4 | T04 / AC-4 | 隔离标准与专用构建，运行核心、隔离、专用 check_csn.sh、受影响测试、Python 检查和 diff 检查。 | 通过 |
| V5 | T04 / 全部 | Verifier 独立复核最终完整差异与证据，未执行或中断不计通过。 | 通过 |

未改提交或快照热路径。若发现影响关键性能指标，以 11dba109 同机同负载交替五轮中位数比较吞吐和 P99，逐项退化不得超过 20%。

## v1.1 自检

基线 11dba109 加工作树，SHA256 前 12 位分别为解码器 2286b2ae1122、xid64.py 38be3602cf8e、0023 f8244893ba1e、series.csn 376ffe35f53a。隔离源码副本已逐个比对。openEuler aarch64，GCC 12.3.1，PG17.5，独立安装及数据目录，普通用户运行。以下结果为最终实现，旧共享辅助函数版的结果不计。

- V1。在标准版和专用版旧代码仅加入相同解码长度断言，两者执行实际 DELETE 均触发断言，驱动返回 1。修复后两版均通过 test_decoding 主键、FULL、NOTHING 的三项内容断言和元组长度断言。标准版 xid 为 4 字节，专用版为 8 字节。测试在 wal_level=logical 且预载 neon_rmgr 的独立集群执行 xid64.verify_delete_identity。未注入人为损坏的 WAL。
- V2。将新隔离用例单独放入旧内核运行，两次 40P01。修复后 detach-partition-concurrently-3 的 20 个排列连续四轮通过，改名并替换时得到预期 55000，按新名收尾成功。csn.py 覆盖取消、AP 晚访问、缓存计划、快照传递及恢复。
- V3。按 PG17 条件编译行分隔，之前 11569 字节与 HEAD 逐字一致。git diff --exit-code HEAD -- compute_tools pg_patches/v17/series 返回 0。
- V4。以 PG_CFLAGS='-O1 -g1 -fsigned-char' 和 PG_CONFIGURE_OPTS='--enable-debug --with-openssl --enable-cassert --enable-depend --with-libseccomp --enable-tap-tests --enable-injection-points' 构建。make postgres-check-v17 加标准版 src/test/isolation 的 make check，以及 make POSTGRES_VERSIONS=v17 postgres-check-csn-v17 均返回 0。两版各通过 222 项核心和 117 项隔离测试。专用版还通过 CSN 发布、检查点、恢复、XID64、堆页 WAL 与逻辑复制检查。补丁重放 make PG_V17_SERIES=series.csn postgres-check-patches-v17、scripts.test_prepare_postgres 六项、xid64.py 的 Ruff format --check、Ruff check、mypy 与 git diff --check 全部返回 0。

临时证据在 /tmp 下。csn-review-t01.3oXVTh8a 中的 assertion17.txt、run-fixed17.log 和 xid64_17.log 对应 V1。csn-detach-review.tNP8y9lc 中 runs/{sqlstate,sqlstate_fixed}/log/postmaster.log、fixed.log、repeat1.log、repeat2.log、fixed-verbose.log 对应 V2。csn-review.tKXSaNuQ/logs 中 std17.log、std17-ctrl2.log、std17-identity.log、csn17-final.log、csn17-identity.log 对应两版自检。

## 补充检查

- 专用版 TEMP_CONFIG 分别设为 csn_visibility=verify 和 legacy，执行 make -s -j3 -C build/csn/v17 check 以及 src/test/isolation 的 make check。每个模式均通过 222+117，退出码 0，见 modes.log。
- 临时集成用例在 neon_simple_env 启动的 PG17 专用计算节点执行同一 verify_delete_identity，确认断言开启、XID 宽度 8。1 项通过，退出码 0，见 neondel-final.log。标准版独立集群由临时驱动调用同一用例，专用版已在 xid64.py 的常规检查中调用。
- 首次临时集成用例因启动器将 core 硬上限设为 0 导致 compute_ctl 的 setrlimit 失败。退出时容器 PID 1 未回收服务进程，停止检查超时。去除临时限制，用子进程回收器运行，未修改仓库脚本和测试。neondel.log 为失败记录，suite.log、suite-final.log 两轮检查均在集成用例前主动中断（143），不计为通过。

## 独立审查

plan_review 在独立临时目录按固定基线完整重放 series.csn，系列摘要 a983b2c600af，源码树摘要 a81be153e21e。确认 0023 涉及的三个文件与隔离实测版本逐字相同。亲自在 PG17.5 专用版复验三种 DELETE 和单独的 pg_isolation_regress 临时集群 20 个排列，通过且无 40P01，同名替换得到 55000。独立核对两版旧代码断言、死锁日志、所有 PG 回归、PG16 及跨版本范围。T01、T02 与 V3 通过，无必须修改项。标准版三种 DELETE 暂由手工调用，日常 CI 可另行接入。

## V4 集成结果

在隔离副本用 Rust 1.88.0、Python 3.11、Poetry 2.1.4，按锁文件安装依赖。为 postgres_ffi 准备其余版本的原始头文件，设置 MAKEFLAGS=POSTGRES_VERSIONS=v17、CARGO_BUILD_JOBS=6，在子进程回收器下执行 `poetry run bash scripts/check_csn.sh`。测试代码及检查脚本与工作树逐字一致。

最终 suite-reaped.log 退出码 0。核心 222、隔离 117 全过。五组 Rust 定向检查分别为 8、10、11、1、16，共 46 项通过。src/build/csn/reports/csn.xml 记录 PG17 集成 15 项通过，0 失败、0 错误、0 跳过，217.58 秒。夹具清理空目录时记录了 18 次 pg_dynshmem 的 ENOTDIR。compute_tools/src/compute.rs 将该路径链接到 /dev/shm，test_runner/fixtures/neon_fixtures.py 尝试对链接执行 rmdir。该清理日志与本次 PG17 修改无关，保留原有行为。

## V5 最终验收

plan_review 核对最终工作树、独立重放摘要、四项交付物、原检查脚本、pytest 用例和夹具与测试副本的一致性，并独立解析 XML、复核各组日志和回收器的退出码传递。V4、V5 通过，无必须修改项。完整 Neon 脚本由主会话执行一次成功，审查者复核证据，未重复运行完整套件。未做性能量化或损坏 WAL 注入。
