package com.gauntlet.matching.engine;

import com.gauntlet.common.events.BookSnapshot;
import com.gauntlet.common.events.Execution;
import com.gauntlet.common.events.Order;
import com.gauntlet.matching.domain.OrderBook;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Naive baseline: every book operation is guarded by a single {@link ReentrantLock}.
 *
 * <p>Correct under any number of concurrent matcher threads, but serializes them and pays
 * the lock-acquisition cost. The time spent <em>waiting</em> for the lock is recorded as
 * {@code matching.lock.wait} so contention is visible in {@code /actuator/metrics} and can
 * be compared against {@link SingleWriterMatchingStrategy} (which has no such cost).
 */
public final class LockedMatchingStrategy implements MatchingStrategy {

    private final OrderBook book;
    private final ReentrantLock lock = new ReentrantLock();
    private final Timer lockWait;

    public LockedMatchingStrategy(OrderBook book, MeterRegistry registry) {
        this.book = book;
        this.lockWait = Timer.builder("matching.lock.wait")
                .description("Time spent waiting to acquire the order-book lock")
                .tag("strategy", name())
                .register(registry);
    }

    @Override
    public List<Execution> match(Order order) {
        acquire();
        try {
            return book.match(order);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public BookSnapshot snapshot(int depth) {
        acquire();
        try {
            return book.snapshot(depth);
        } finally {
            lock.unlock();
        }
    }

    private void acquire() {
        long start = System.nanoTime();
        lock.lock();
        lockWait.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
    }

    @Override
    public String name() {
        return "locked";
    }
}
