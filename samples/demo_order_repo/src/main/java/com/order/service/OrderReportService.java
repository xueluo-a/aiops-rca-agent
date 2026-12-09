package com.order.service;

import java.time.LocalDate;
import java.util.List;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * 订单日报导出服务（Phase 2B Code MCP 排查演练靶场）。
 *
 * 问题特征（与 samples/hikari_pool_exhausted.log 精确对应）：
 * 1. exportDailyOrders 使用 @Transactional(readOnly = false) 包裹整段慢查询与 CSV 拼装；
 * 2. SELECT * FROM t_order_detail 全表扫描耗时 ~28s，事务结束前始终不释放 HikariCP 连接；
 * 3. 高并发导出时占满 maximum-pool-size=20，导致主交易 checkout 接口拿不到连接报 503。
 */
@Service
public class OrderReportService {

    private final JdbcTemplate jdbcTemplate;

    public OrderReportService(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Transactional(timeout = 60)
    public String exportDailyOrders(LocalDate startDate, String status) {
        String sql = "SELECT * FROM t_order_detail "
                + "WHERE create_time >= ? AND status = ? "
                + "ORDER BY id DESC";

        // 故障点：长事务内执行无索引大表扫描并全量拉入内存，长期占用 HikariPool-1 连接（28s+）
        List<String> rows = jdbcTemplate.query(
                sql,
                (rs, rowNum) -> rs.getLong("id") + "," + rs.getString("order_no"),
                startDate.atStartOfDay(),
                status
        );

        StringBuilder csv = new StringBuilder();
        csv.append("id,order_no\n");
        for (String row : rows) {
            csv.append(row).append("\n");
        }
        return csv.toString();
    }
}
