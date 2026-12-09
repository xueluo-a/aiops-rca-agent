# JVM 堆内存溢出 (OutOfMemoryError) 应急处置 SOP

## 1. 典型告警特征与报错指纹
- 关键异常：`java.lang.OutOfMemoryError: Java heap space` 或 `GC overhead limit exceeded`。
- 伴随指标：Old Gen 使用率持续逼近 100%，频繁触发 Full GC（STW 时间剧增），健康检查探针超时触发 Pod 反复重启。

## 2. 常见代码根因模式
- 未限制条数的全量查询（如一次加载百万级对象到 `List` / `Map`）、大文件一次性读入字节数组、静态集合缓存无界增长未设置淘汰策略。

## 3. 紧急止血步骤（高危变更，需触发 HITL 人工审批）
1. 重启异常实例前务必先保留现场证据：使用 `jmap -dump:live,format=b,file=/tmp/heap.hprof <pid>` 导出堆快照（或确认已配置 `-XX:+HeapDumpOnOutOfMemoryError`）。
2. 执行 `restart_unhealthy_pod_and_enable_fallback` 摘除流量、平滑重启并临时限流，避免雪崩。
3. 核查容器内存限额与 `-Xmx` 参数配比（建议 `-Xmx` 不超过容器内存 Limit 的 75%）。

## 4. 根治改造规范
- 用 MAT / VisualVM 分析 `.hprof` 支配树定位泄漏对象，将全量加载改为流式分页，并为本地缓存补充容量上限与 TTL。
