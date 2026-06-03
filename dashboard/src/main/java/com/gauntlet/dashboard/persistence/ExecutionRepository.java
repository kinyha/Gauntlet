package com.gauntlet.dashboard.persistence;

import com.gauntlet.common.events.Execution;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;

/**
 * Persists executions to Postgres. Insert is idempotent via the primary key on
 * {@code exec_id} + {@code ON CONFLICT DO NOTHING}, so redelivery never double-counts.
 */
@Repository
public class ExecutionRepository {

    private static final String INSERT = """
            INSERT INTO executions
                (exec_id, instrument, price, qty, buy_order_id, sell_order_id, buy_bot_id, sell_bot_id, ts)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (exec_id) DO NOTHING
            """;

    private final JdbcTemplate jdbc;

    public ExecutionRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void save(Execution e) {
        jdbc.update(INSERT,
                e.execId(),
                e.instrument(),
                e.price(),
                e.qty(),
                e.buyOrderId(),
                e.sellOrderId(),
                e.buyBotId(),
                e.sellBotId(),
                new Timestamp(e.ts()));
    }

    public long count() {
        Long c = jdbc.queryForObject("SELECT count(*) FROM executions", Long.class);
        return c == null ? 0 : c;
    }
}
