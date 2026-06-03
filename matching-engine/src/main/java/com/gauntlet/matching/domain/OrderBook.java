package com.gauntlet.matching.domain;

import com.gauntlet.common.events.BookLevel;
import com.gauntlet.common.events.BookSnapshot;
import com.gauntlet.common.events.Execution;
import com.gauntlet.common.events.Order;
import com.gauntlet.common.events.OrderType;
import com.gauntlet.common.events.Side;

import java.math.BigDecimal;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

/**
 * A price-time-priority limit order book for a single instrument.
 *
 * <p>NOT thread-safe by design: it is owned exclusively by one matcher thread
 * (single-writer per instrument). Ordering of incoming orders is guaranteed by
 * the Kafka partition, so no locks are needed on the book itself.
 *
 * <ul>
 *   <li>bids: price -&gt; FIFO queue, ordered so the best (highest) price is first.</li>
 *   <li>asks: price -&gt; FIFO queue, ordered so the best (lowest) price is first.</li>
 * </ul>
 */
public final class OrderBook {

    private final String instrument;
    private final TreeMap<BigDecimal, Deque<RestingOrder>> bids = new TreeMap<>(Collections.reverseOrder());
    private final TreeMap<BigDecimal, Deque<RestingOrder>> asks = new TreeMap<>();
    private long version;

    public OrderBook(String instrument) {
        this.instrument = instrument;
    }

    /**
     * Matches an incoming order against the opposite side using price-time priority,
     * resting any LIMIT remainder. Returns the executions produced (possibly empty).
     */
    public List<Execution> match(Order incoming) {
        List<Execution> executions = new ArrayList<>();
        long remaining = incoming.qty();
        boolean incomingIsBuy = incoming.side() == Side.BUY;
        TreeMap<BigDecimal, Deque<RestingOrder>> opposite = incomingIsBuy ? asks : bids;

        while (remaining > 0 && !opposite.isEmpty()) {
            Map.Entry<BigDecimal, Deque<RestingOrder>> best = opposite.firstEntry();
            BigDecimal bestPrice = best.getKey();
            if (!crosses(incoming, incomingIsBuy, bestPrice)) {
                break;
            }

            Deque<RestingOrder> queue = best.getValue();
            while (remaining > 0 && !queue.isEmpty()) {
                RestingOrder resting = queue.peekFirst();
                long traded = Math.min(remaining, resting.remainingQty());

                executions.add(buildExecution(incoming, incomingIsBuy, resting, bestPrice, traded));
                remaining -= traded;
                resting.reduce(traded);
                if (resting.remainingQty() == 0) {
                    queue.pollFirst();
                }
            }
            if (queue.isEmpty()) {
                opposite.remove(bestPrice);
            }
        }

        // LIMIT remainder rests in the book; MARKET remainder is cancelled.
        if (remaining > 0 && incoming.type() == OrderType.LIMIT) {
            TreeMap<BigDecimal, Deque<RestingOrder>> side = incomingIsBuy ? bids : asks;
            side.computeIfAbsent(incoming.price(), p -> new ArrayDeque<>())
                    .addLast(new RestingOrder(incoming.orderId(), incoming.botId(),
                            incoming.side(), incoming.price(), remaining));
        }

        version++;
        return executions;
    }

    private static boolean crosses(Order incoming, boolean incomingIsBuy, BigDecimal bestPrice) {
        if (incoming.type() == OrderType.MARKET) {
            return true;
        }
        return incomingIsBuy
                ? incoming.price().compareTo(bestPrice) >= 0
                : incoming.price().compareTo(bestPrice) <= 0;
    }

    private Execution buildExecution(Order incoming, boolean incomingIsBuy, RestingOrder resting,
                                     BigDecimal price, long qty) {
        String buyOrderId = incomingIsBuy ? incoming.orderId() : resting.orderId();
        String sellOrderId = incomingIsBuy ? resting.orderId() : incoming.orderId();
        String buyBotId = incomingIsBuy ? incoming.botId() : resting.botId();
        String sellBotId = incomingIsBuy ? resting.botId() : incoming.botId();
        return new Execution(
                UUID.randomUUID().toString(),
                instrument,
                price,
                qty,
                buyOrderId,
                sellOrderId,
                buyBotId,
                sellBotId,
                System.currentTimeMillis());
    }

    /** Builds an immutable top-{@code depth} snapshot of the current book. */
    public BookSnapshot snapshot(int depth) {
        return new BookSnapshot(
                instrument,
                topLevels(bids, depth),
                topLevels(asks, depth),
                version,
                System.currentTimeMillis());
    }

    private static List<BookLevel> topLevels(TreeMap<BigDecimal, Deque<RestingOrder>> side, int depth) {
        List<BookLevel> levels = new ArrayList<>();
        for (Map.Entry<BigDecimal, Deque<RestingOrder>> entry : side.entrySet()) {
            if (levels.size() >= depth) {
                break;
            }
            long total = 0;
            for (RestingOrder o : entry.getValue()) {
                total += o.remainingQty();
            }
            levels.add(new BookLevel(entry.getKey(), total));
        }
        return levels;
    }

    public long version() {
        return version;
    }
}
