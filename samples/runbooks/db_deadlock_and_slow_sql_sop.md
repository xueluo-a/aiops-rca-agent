# 数据库死锁与慢查询超时雪崩 SOP

## 1. 典型告警特征与报错指纹
- 关键异常：`Deadlock found when trying to get lock`、`Lock wait timeout exceeded`、上游微服务大量 `500` / `503` / `timeout`。
- 常见诱因：多事务以相反顺序更新多张表或同一张表的多行记录；长事务内掺杂外部 HTTP RPC 调用导致锁持有时间暴涨。

## 2. 紧急止血与排查步骤（高危变更，需触发 HITL 人工审批）
1. 采集数据库 `SHOW ENGINE INNODB STATUS`（或 PostgreSQL `pg_locks` / `pg_stat_activity`）确认阻塞源头事务 PID。
2. 对阻塞核心链路的孤立长事务或死锁源头执行限流隔离或重启异常实例（需人工确认影响面）。
3. 对高频超时 SQL 执行 `EXPLAIN ANALYZE`，确认是否因隐式类型转换、函数包裹索引列导致索引失效退化为表锁。

## 3. 根治改造规范
- 统一多表更新加锁顺序（如按主键 `id` 升序加锁），严禁在数据库事务内调用外部 HTTP 接口。
- 为所有 RPC 与数据库 Statement 配置显式超时（如 `statement_timeout`）与有限次指数退避重试。
