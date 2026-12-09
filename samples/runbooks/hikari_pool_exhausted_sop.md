# HikariCP 数据库连接池耗尽排查与止血 SOP

## 1. 典型告警特征与报错指纹
- 关键异常：`HikariPool-1 - Connection is not available, request timed out after 30000ms`
- 上层联动症状：`CannotCreateTransactionException`、接口大面积返回 `HTTP 503 Service Unavailable`，监控显示 `Active connections == maximum-pool-size`（如 `20/20`）、`idle=0`、`pendingThreads > 0`。

## 2. 常见代码根因模式（需配合 Code MCP 交叉核验）
- 在带有 `@Transactional` 注解的报表导出、批量对账方法（如 `OrderReportService.exportDailyOrders`）中执行无索引全表扫描 `SELECT * FROM t_order_detail`。
- 事务持续持有数据库连接做内存拼装（CSV/Excel），导致连接长达 20s~30s 不归还，占满 `maximum-pool-size` 后拖垮主交易结账接口。

## 3. 紧急止血步骤（高危变更，需触发 HITL 人工审批）
1. 立即对高耗接口（如 `/api/orders/export`）执行临时限流或熔断降级（`kill_slow_queries_and_rate_limit`），快速释放连接池。
2. 终止数据库侧阻塞超过 20 秒的慢查询会话（`pg_terminate_backend` 或 MySQL `KILL QUERY`）。
3. 注意：单纯临时调大 `maximum-pool-size` 在慢查询未止血前无效，反而会压垮数据库 CPU 与锁资源。

## 4. 根治改造规范
- 去掉纯导出/只读大查询方法上的 `@Transactional` 长事务注解，改为游标/主键分页分批拉取。
- 为核心查询条件列（例如 `t_order_detail(create_time, status)`）补充联合索引，避免全表扫。
- 重资产报表导出与核心交易链路做数据源/读库分离（读写分离或离线异步导出）。
