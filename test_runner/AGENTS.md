# Neon 测试

## 用例放置

- 仅需 SQL 连接的 Neon 回归在 [sql_regress](sql_regress/) 同步提交 `sql/<name>.sql`、`expected/<name>.out` 和 [parallel_schedule](sql_regress/parallel_schedule) 条目。执行入口为 `./scripts/pytest test_runner/regress/test_pg_regress.py::test_sql_regress`。
- 跨组件测试放在 [regress](regress/)，复用 [fixtures](fixtures/)。每个用例独立分配租户、端口和临时目录，在失败路径也恢复故障点并释放资源。用可观测状态和有界等待控制交错，避免依赖固定睡眠。
- 性能用例放在 [performance](performance/README.md)，复用 [benchmark_fixture](fixtures/benchmark_fixture.py) 采集指标。显式选择文件并串行运行，如 `./scripts/pytest -n 0 test_runner/performance/test_perf_pgbench.py::test_pgbench`。

## 核对运行环境

- 以上命令在仓库根目录运行。依照[运行指南](README.md)准备启用 `testing` 的构建，核对 `NEON_BIN`、`POSTGRES_DISTRIB_DIR` 和实际 PG 版本。
- [pytest.ini](../pytest.ini) 默认忽略性能目录并排除 `remote_cluster`。用相同参数加 `--collect-only -q` 检查用例与参数集合，正式执行时用 `-ra` 查看跳过原因，按需用 `--junitxml` 留存结果。
