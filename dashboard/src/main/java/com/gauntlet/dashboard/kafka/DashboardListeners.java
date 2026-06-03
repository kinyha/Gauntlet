package com.gauntlet.dashboard.kafka;

import com.gauntlet.common.Topics;
import com.gauntlet.common.events.BookSnapshot;
import com.gauntlet.common.events.Execution;
import com.gauntlet.dashboard.model.MarketState;
import com.gauntlet.dashboard.persistence.ExecutionRepository;
import com.gauntlet.dashboard.web.SseEmitters;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Consumes executions and book updates: persists trades, updates the in-memory view
 * and pushes everything to connected browsers via SSE.
 *
 * <p>Offsets are committed manually only after the work succeeds (at-least-once).
 * Combined with the idempotent DB upsert, redelivery is safe.
 */
@Component
public class DashboardListeners {

    private final MarketState state;
    private final ExecutionRepository repository;
    private final SseEmitters emitters;

    public DashboardListeners(MarketState state, ExecutionRepository repository, SseEmitters emitters) {
        this.state = state;
        this.repository = repository;
        this.emitters = emitters;
    }

    @KafkaListener(topics = Topics.EXECUTIONS, groupId = "dashboard-executions")
    public void onExecution(Execution execution, Acknowledgment ack) {
        repository.save(execution);
        state.onExecution(execution);
        emitters.broadcast("trade", execution);
        emitters.broadcast("leaderboard", state.leaderboard());
        ack.acknowledge();
    }

    @KafkaListener(topics = Topics.BOOK_UPDATES, groupId = "dashboard-book")
    public void onBook(BookSnapshot snapshot, Acknowledgment ack) {
        state.onBook(snapshot);
        emitters.broadcast("book", snapshot);
        ack.acknowledge();
    }
}
