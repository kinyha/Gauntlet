package com.gauntlet.matching.engine;

import com.gauntlet.common.events.BookSnapshot;
import com.gauntlet.common.events.Execution;
import com.gauntlet.common.events.Order;
import com.gauntlet.matching.domain.OrderBook;

import java.util.List;

/**
 * Lock-free strategy: the {@link OrderBook} is mutated directly with no synchronization.
 *
 * <p>This is safe ONLY because a single thread ever calls these methods — guaranteed by
 * Kafka (one partition per instrument) and the listener running with concurrency 1. There
 * is no happens-before edge to other threads here; cross-thread visibility of the book is
 * handled by {@link MatchingService} publishing each snapshot through a {@code volatile}
 * field (copy-on-write).
 */
public final class SingleWriterMatchingStrategy implements MatchingStrategy {

    private final OrderBook book;

    public SingleWriterMatchingStrategy(OrderBook book) {
        this.book = book;
    }

    @Override
    public List<Execution> match(Order order) {
        return book.match(order);
    }

    @Override
    public BookSnapshot snapshot(int depth) {
        return book.snapshot(depth);
    }

    @Override
    public String name() {
        return "single-writer";
    }
}
