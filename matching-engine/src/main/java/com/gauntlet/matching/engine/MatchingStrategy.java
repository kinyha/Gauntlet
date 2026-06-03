package com.gauntlet.matching.engine;

import com.gauntlet.common.events.BookSnapshot;
import com.gauntlet.common.events.Execution;
import com.gauntlet.common.events.Order;

import java.util.List;

/**
 * Concurrency strategy around the {@link com.gauntlet.matching.domain.OrderBook}.
 *
 * <p>Two implementations exist so the throughput/latency trade-off can be demonstrated:
 * <ul>
 *   <li>{@link LockedMatchingStrategy} — the "naive" baseline: every book operation runs
 *       under a {@link java.util.concurrent.locks.ReentrantLock}. Correct even if multiple
 *       matcher threads share the book, but pays lock-acquisition cost (contention).</li>
 *   <li>{@link SingleWriterMatchingStrategy} — no locks at all. Correctness relies on the
 *       book being touched by a single thread, which the Kafka partition guarantees
 *       (one partition per instrument + listener concurrency 1). The senior-level move:
 *       "removed the locks by going single-writer per partition".</li>
 * </ul>
 */
public interface MatchingStrategy {

    /** Matches an incoming order, resting any LIMIT remainder. Returns produced executions. */
    List<Execution> match(Order order);

    /** Builds an immutable top-{@code depth} snapshot of the book. */
    BookSnapshot snapshot(int depth);

    /** Strategy id, used as a Micrometer tag and in logs. */
    String name();
}
