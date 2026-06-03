package com.gauntlet.matching.engine;

import com.gauntlet.common.Topics;
import com.gauntlet.common.events.BookSnapshot;
import com.gauntlet.common.events.Execution;
import com.gauntlet.common.events.Order;
import com.gauntlet.matching.domain.OrderBook;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Consumes orders, matches them, and publishes executions plus book snapshots.
 *
 * <p>Single-writer per instrument: the listener container runs with concurrency 1, so
 * exactly one thread mutates the {@link OrderBook}. No locks are taken on the book.
 * The latest snapshot is exposed via a {@code volatile} reference (copy-on-write) so
 * other threads (e.g. an HTTP/actuator reader) can read a consistent book without
 * ever observing a torn state.
 */
@Service
public class MatchingService {

    private static final Logger log = LoggerFactory.getLogger(MatchingService.class);
    private static final int MAX_SEEN_IDS = 100_000;

    private final KafkaTemplate<String, Object> kafka;
    private final OrderBook book;
    private final int snapshotDepth;

    /** Bounded LRU-ish set of processed order ids for idempotency against redelivery. */
    private final Map<String, Boolean> seenOrderIds = Collections.synchronizedMap(
            new LinkedHashMap<>(1024, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                    return size() > MAX_SEEN_IDS;
                }
            });

    /** Copy-on-write latest snapshot, readable by other threads. */
    private volatile BookSnapshot latest;

    public MatchingService(KafkaTemplate<String, Object> kafka,
                           @Value("${gauntlet.matching.instrument:GLT}") String instrument,
                           @Value("${gauntlet.matching.snapshot-depth:10}") int snapshotDepth) {
        this.kafka = kafka;
        this.book = new OrderBook(instrument);
        this.snapshotDepth = snapshotDepth;
        this.latest = book.snapshot(snapshotDepth);
    }

    @KafkaListener(topics = Topics.ORDERS, groupId = "matching-engine", concurrency = "1")
    public void onOrder(Order order) {
        if (order.orderId() != null && seenOrderIds.putIfAbsent(order.orderId(), Boolean.TRUE) != null) {
            log.debug("duplicate order {} ignored", order.orderId());
            return;
        }

        List<Execution> executions = book.match(order);
        for (Execution exec : executions) {
            kafka.send(Topics.EXECUTIONS, exec.instrument(), exec);
        }

        BookSnapshot snapshot = book.snapshot(snapshotDepth);
        this.latest = snapshot;
        kafka.send(Topics.BOOK_UPDATES, snapshot.instrument(), snapshot);

        if (!executions.isEmpty()) {
            log.info("order {} produced {} execution(s), book v{}",
                    order.orderId(), executions.size(), snapshot.version());
        }
    }

    /** Latest book snapshot for concurrent readers (never torn). */
    public BookSnapshot latestSnapshot() {
        return latest;
    }
}
